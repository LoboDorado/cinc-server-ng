package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/cinc-project/cinc-server-ng/internal/store"
)

// The compliance-profile routes serve the InSpec profiles a chef-client
// downloads in its Compliance Phase, when node['audit']['fetcher'] is
// "chef-server". Chef Infra Server proxies these paths to Chef Automate's
// profile store; cinc-server-ng proxies them to a profile store with
// cinc-collector's API (GET {base}/{namespace}/{name}[/{version}]/tar). As with the
// data-collector route, the node signs its request with its own key and the
// server adds its own token, so nodes never hold a profile-store credential.
//
// chef-client builds the path in lib/chef/compliance/fetcher/chef_server.rb:
//
//	[/compliance]/organizations/{org}/owners/{owner}/compliance/{profile}[/version/{version}]/tar
//
// with the /compliance prefix whenever its fetcher or reporter is a
// chef-server one. The owner is the profile's namespace in the store, so
// a node's compliance: 'security/cis-rhel9' is the store's security/cis-rhel9.
// The org sent to the store is the request's, which the store refuses
// unless its token belongs to that org: a server holding one org's token
// can't serve that org's profiles to another org's nodes.

// complianceProfilesConfig holds the profile store's address and the
// server's credential for it. The zero value leaves the routes unregistered.
type complianceProfilesConfig struct {
	base    *url.URL
	token   string
	timeout time.Duration
	client  *http.Client
}

// newComplianceProfilesConfig builds the configuration for
// WithComplianceProfiles. An empty or unparsable rawURL disables the routes,
// as for the data collector (server.New validates the URL for the
// standalone binary).
func newComplianceProfilesConfig(rawURL, token string, timeout time.Duration) complianceProfilesConfig {
	if rawURL == "" {
		return complianceProfilesConfig{}
	}
	base, err := url.Parse(rawURL)
	if err != nil || base.Scheme == "" || base.Host == "" {
		return complianceProfilesConfig{}
	}
	base.Path = strings.TrimSuffix(base.Path, "/")
	base.RawPath = ""
	client := &http.Client{
		// A redirect would carry the server's token to wherever it points.
		// The profile store answers directly, so take its answer as given.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return complianceProfilesConfig{base: base, token: token, timeout: timeout, client: client}
}

// WithComplianceProfiles configures the compliance-profile routes: rawURL is
// the profile store's API base (cinc-collector's
// https://<host>/api/v0/profiles), token the credential sent to it as a
// bearer token, and timeout how long a download may take before failing
// with 502. An empty rawURL leaves the routes unregistered.
func WithComplianceProfiles(rawURL, token string, timeout time.Duration) Option {
	return func(a *API) {
		a.complianceProfiles = newComplianceProfilesConfig(rawURL, token, timeout)
	}
}

func (a *API) registerComplianceProfileRoutes(mux *recordingMux) {
	if a.complianceProfiles.base == nil {
		return
	}
	for _, prefix := range []string{"/compliance/organizations/{org}", "/organizations/{org}"} {
		p := "GET " + prefix + "/owners/{owner}/compliance/{profile}"
		mux.HandleFunc(p+"/tar", a.getComplianceProfile)
		mux.HandleFunc(p+"/version/{version}/tar", a.getComplianceProfile)
	}
}

// getComplianceProfile streams one profile tarball from the profile store.
// Only the org's own clients and members may download its profiles. The
// route is a read, which classifyRequest leaves open, so the check is here.
func (a *API) getComplianceProfile(w http.ResponseWriter, r *http.Request) {
	org := a.org(w, r)
	if org == nil {
		return
	}
	if !a.orgMemberOrClient(w, r, org) {
		return
	}

	// Each segment is escaped on its own, so a name holding an escaped "/"
	// stays one segment, and a dot segment, which would climb out of the
	// profile store's path, is refused.
	cfg := a.complianceProfiles
	escaped := cfg.base.EscapedPath()
	segments := []string{r.PathValue("owner"), r.PathValue("profile")}
	if v := r.PathValue("version"); v != "" {
		segments = append(segments, v)
	}
	for _, s := range segments {
		if s == "." || s == ".." {
			writeError(w, http.StatusBadRequest, "Invalid compliance profile owner, name or version '"+s+"'")
			return
		}
		escaped += "/" + url.PathEscape(s)
	}
	escaped += "/tar"
	dest := *cfg.base
	dest.Path, _ = url.PathUnescape(escaped)
	dest.RawPath = escaped
	dest.RawQuery = url.Values{"org": {org.Name()}}.Encode()

	ctx := r.Context()
	if cfg.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dest.String(), nil)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if cfg.token != "" {
		req.Header.Set("Authorization", "Bearer "+cfg.token)
	}
	resp, err := cfg.client.Do(req)
	if err != nil {
		writeError(w, http.StatusBadGateway, "compliance profile store unreachable: "+err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
		ct := resp.Header.Get("Content-Type")
		if ct == "" {
			ct = "application/x-gzip"
		}
		w.Header().Set("Content-Type", ct)
		if cl := resp.Header.Get("Content-Length"); cl != "" {
			w.Header().Set("Content-Length", cl)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.Copy(w, resp.Body)
	case http.StatusNotFound:
		writeError(w, http.StatusNotFound, profileStoreMessage(resp, "compliance profile not found"))
	default:
		// The store refusing the server's own token, or failing, is not the
		// node's doing, so it's a gateway error rather than the store's status.
		writeError(w, http.StatusBadGateway, "compliance profile store answered "+resp.Status+": "+
			profileStoreMessage(resp, "no error message"))
	}
}

// profileStoreMessage returns the profile store's {"error": [...]} message,
// or fallback if its body carries none.
func profileStoreMessage(resp *http.Response, fallback string) string {
	var body struct {
		Error []string `json:"error"`
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if json.Unmarshal(raw, &body) != nil || len(body.Error) == 0 {
		return fallback
	}
	return strings.Join(body.Error, "; ")
}

// orgMemberOrClient reports whether the request's actor belongs to org: one
// of its clients, a user associated with it, or the superuser. Otherwise it
// writes 403 and returns false. A client reaches here only after the
// authentication layer found it in this org, since clients are looked up in
// the org the path names.
func (a *API) orgMemberOrClient(w http.ResponseWriter, r *http.Request, org *store.Org) bool {
	actor, ok := actorFromContext(r.Context())
	if !ok || actor.IsGlobalAdmin || actor.IsClient {
		return true
	}
	_, member, err := org.Get(assocColl, actor.Name)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return false
	}
	if !member {
		writeError(w, http.StatusForbidden, "You are not a member of this organization.")
		return false
	}
	return true
}
