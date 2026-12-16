package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// fakeProfileStore stands in for cinc-collector's profile API. It records
// each request it gets and answers with status and body.
type fakeProfileStore struct {
	mu     sync.Mutex
	status int
	body   string
	got    []*http.Request
}

func (f *fakeProfileStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.got = append(f.got, r.Clone(r.Context()))
	status, body := f.status, f.body
	f.mu.Unlock()
	if status != http.StatusOK {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func (f *fakeProfileStore) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.got)
}

func (f *fakeProfileStore) last(t *testing.T) *http.Request {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.got) == 0 {
		t.Fatal("the profile store got no request")
	}
	return f.got[len(f.got)-1]
}

func startProfileServer(t *testing.T, store *fakeProfileStore) *Server {
	t.Helper()
	upstream := httptest.NewServer(store)
	t.Cleanup(upstream.Close)
	return startServer(t, Options{
		Orgs:                  []string{"acme", "other"},
		EnforceACL:            true,
		DataCollectorToken:    "server-secret",
		ComplianceProfilesURL: upstream.URL + "/api/v0/profiles",
	})
}

// chef-client's chef-server fetcher downloads a compliance profile from
// /compliance/organizations/{org}/owners/{owner}/compliance/{profile}
// [/version/{version}]/tar, signed with the node's own key. The server must
// fetch {owner}/{profile} (the owner is the store's namespace) from the
// profile store with its own token and the node's org, the way it forwards
// reports, so nodes never hold a collector token.
func TestComplianceProfileRouteForwardsWithTheServerToken(t *testing.T) {
	store := &fakeProfileStore{status: http.StatusOK, body: "tarball bytes"}
	srv := startProfileServer(t, store)
	nodeKey := createClientAndKey(t, srv, srv.URL()+"/organizations/acme", "node1")

	prefixed := srv.URL() + "/compliance/organizations/acme/owners/admin/compliance/baseline/version/1.0.0/tar"

	// Baseline: an unsigned request is refused before anything is fetched.
	unsigned, err := http.NewRequest("GET", prefixed, nil)
	if err != nil {
		t.Fatal(err)
	}
	if code := statusOf(t, unsigned); code != http.StatusUnauthorized {
		t.Fatalf("unsigned request = %d, want 401", code)
	}
	if store.count() != 0 {
		t.Fatal("an unsigned request reached the profile store")
	}

	for _, tc := range []struct{ url, wantPath string }{
		{prefixed, "/api/v0/profiles/admin/baseline/1.0.0/tar"},
		{srv.URL() + "/compliance/organizations/acme/owners/admin/compliance/baseline/tar", "/api/v0/profiles/admin/baseline/tar"},
		// The same paths without /compliance, which chef-client sends when its
		// fetcher and reporter aren't the chef-server ones.
		{srv.URL() + "/organizations/acme/owners/admin/compliance/baseline/version/1.0.0/tar", "/api/v0/profiles/admin/baseline/1.0.0/tar"},
		{srv.URL() + "/organizations/acme/owners/admin/compliance/baseline/tar", "/api/v0/profiles/admin/baseline/tar"},
	} {
		code, body := doSigned(t, signedAs(t, "node1", nodeKey, "GET", tc.url, ""))
		if code != http.StatusOK || body != "tarball bytes" {
			t.Fatalf("GET %s = %d %q, want 200 with the store's tarball", tc.url, code, body)
		}
		got := store.last(t)
		if got.URL.Path != tc.wantPath {
			t.Errorf("GET %s fetched %s, want %s", tc.url, got.URL.Path, tc.wantPath)
		}
		if org := got.URL.Query().Get("org"); org != "acme" {
			t.Errorf("GET %s passed org %q, want acme", tc.url, org)
		}
		if auth := got.Header.Get("Authorization"); auth != "Bearer server-secret" {
			t.Errorf("GET %s sent Authorization %q, want the server's token", tc.url, auth)
		}
		for name := range got.Header {
			if strings.HasPrefix(strings.ToLower(name), "x-ops-") {
				t.Errorf("GET %s passed the node's %s header on to the store", tc.url, name)
			}
		}
	}
}

// Who may download an org's profiles: its clients and its members. A user
// outside the org is refused, and so is another org's client.
func TestComplianceProfileRouteRequiresOrgMembership(t *testing.T) {
	store := &fakeProfileStore{status: http.StatusOK, body: "tarball bytes"}
	srv := startProfileServer(t, store)
	acme := srv.URL() + "/organizations/acme"
	url := srv.URL() + "/compliance/organizations/acme/owners/admin/compliance/baseline/tar"

	outsiderKey := []byte(createUser(t, srv, `{"name":"mallory"}`))
	if code := statusOf(t, signedAs(t, "mallory", outsiderKey, "GET", url, "")); code != http.StatusForbidden {
		t.Errorf("a user outside the org = %d, want 403", code)
	}
	if code := statusOf(t, signedAs(t, "other-validator", srv.ValidatorKey("other"), "GET", url, "")); code != http.StatusUnauthorized {
		t.Errorf("another org's client = %d, want 401", code)
	}
	if store.count() != 0 {
		t.Fatalf("a refused request reached the profile store %d time(s)", store.count())
	}

	memberKey := []byte(createUser(t, srv, `{"name":"bob"}`))
	if code := statusOf(t, signed(t, srv, "POST", acme+"/users", `{"username":"bob"}`)); code != http.StatusCreated {
		t.Fatalf("associate bob = %d, want 201", code)
	}
	if code := statusOf(t, signedAs(t, "bob", memberKey, "GET", url, "")); code != http.StatusOK {
		t.Errorf("an org member = %d, want 200", code)
	}
}

// The profile store's answers: a missing profile stays a 404 for the node,
// while the store refusing the server's own token is the server's
// misconfiguration, a 502, not something the node did.
func TestComplianceProfileRouteMapsProfileStoreErrors(t *testing.T) {
	for _, tc := range []struct {
		status   int
		body     string
		wantCode int
		wantText string
	}{
		{http.StatusNotFound, `{"error":["profile not found"]}`, http.StatusNotFound, "profile not found"},
		{http.StatusUnauthorized, `{"error":["invalid or revoked token"]}`, http.StatusBadGateway, "invalid or revoked token"},
		{http.StatusForbidden, `{"error":["this token is not scoped to org acme"]}`, http.StatusBadGateway, "not scoped to org acme"},
		{http.StatusInternalServerError, `{"error":["failed to read profile tarball"]}`, http.StatusBadGateway, "failed to read profile tarball"},
	} {
		store := &fakeProfileStore{status: tc.status, body: tc.body}
		srv := startProfileServer(t, store)
		url := srv.URL() + "/compliance/organizations/acme/owners/admin/compliance/baseline/tar"
		code, body := doSigned(t, signedAs(t, "acme-validator", srv.ValidatorKey("acme"), "GET", url, ""))
		if code != tc.wantCode || !strings.Contains(body, tc.wantText) {
			t.Errorf("store answered %d: server answered %d %s, want %d mentioning %q", tc.status, code, body, tc.wantCode, tc.wantText)
		}
		if !strings.HasPrefix(body, `{"error":[`) {
			t.Errorf("store answered %d: server's error is not JSON: %s", tc.status, body)
		}
	}

	// An unreachable store.
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	srv := startServer(t, Options{Orgs: []string{"acme"}, EnforceACL: true, DataCollectorToken: "server-secret", ComplianceProfilesURL: deadURL + "/api/v0/profiles"})
	url := srv.URL() + "/compliance/organizations/acme/owners/admin/compliance/baseline/tar"
	if code, body := doSigned(t, signedAs(t, "acme-validator", srv.ValidatorKey("acme"), "GET", url, "")); code != http.StatusBadGateway {
		t.Errorf("unreachable store: server answered %d %s, want 502", code, body)
	}
}

// Without a profile store configured, the routes don't exist.
func TestComplianceProfileRouteIsOffWithoutAProfileStore(t *testing.T) {
	srv := startServer(t, Options{Orgs: []string{"acme"}, EnforceACL: true})
	url := srv.URL() + "/compliance/organizations/acme/owners/admin/compliance/baseline/tar"
	if code := statusOf(t, signedAs(t, "acme-validator", srv.ValidatorKey("acme"), "GET", url, "")); code != http.StatusNotFound {
		t.Errorf("no profile store configured = %d, want 404", code)
	}
}

// The profile name and version come from the node's request, so they must
// not be able to steer the server's token anywhere but the profile store's
// own path: a dot segment is refused, an escaped "/" stays inside its one
// segment, and a redirect from the store is not followed.
func TestComplianceProfileRouteKeepsRequestsInsideTheProfileStore(t *testing.T) {
	store := &fakeProfileStore{status: http.StatusOK, body: "tarball bytes"}
	srv := startProfileServer(t, store)
	base := "/compliance/organizations/acme/owners/admin/compliance/"

	owners := "/compliance/organizations/acme/owners/"
	for _, p := range []string{
		base + "%2E%2E/version/nodes/tar",
		base + "baseline/version/%2E%2E/tar",
		owners + "%2E%2E/compliance/baseline/tar",
	} {
		code, body := doSigned(t, mixlibSigned(t, srv, srv.URL()+p, p))
		if code == http.StatusOK {
			t.Errorf("GET %s = 200 %q, want it refused", p, body)
		}
	}
	if n := store.count(); n != 0 {
		t.Errorf("dot-segment requests reached the profile store %d time(s), last at %s", n, store.last(t).URL.EscapedPath())
	}

	p := base + "a%2Fb/tar"
	if code, body := doSigned(t, mixlibSigned(t, srv, srv.URL()+p, p)); code != http.StatusOK {
		t.Fatalf("GET %s = %d %s, want 200", p, code, body)
	}
	if got := store.last(t).URL.EscapedPath(); got != "/api/v0/profiles/admin/a%2Fb/tar" {
		t.Errorf("an escaped / in the profile name fetched %s, want /api/v0/profiles/admin/a%%2Fb/tar", got)
	}

	// A store that redirects elsewhere: the server must answer 502 and never
	// send its token to the redirect's target.
	target := &fakeProfileStore{status: http.StatusOK, body: "not a profile"}
	targetSrv := httptest.NewServer(target)
	t.Cleanup(targetSrv.Close)
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetSrv.URL+"/api/v0/nodes", http.StatusFound)
	}))
	t.Cleanup(redirect.Close)
	redirected := startServer(t, Options{Orgs: []string{"acme"}, EnforceACL: true, DataCollectorToken: "server-secret", ComplianceProfilesURL: redirect.URL + "/api/v0/profiles"})
	url := redirected.URL() + base + "baseline/tar"
	if code, body := doSigned(t, signedAs(t, "acme-validator", redirected.ValidatorKey("acme"), "GET", url, "")); code != http.StatusBadGateway {
		t.Errorf("a redirecting store: server answered %d %s, want 502", code, body)
	}
	if n := target.count(); n != 0 {
		t.Errorf("the server followed the store's redirect (%d request(s) at the target)", n)
	}
}
