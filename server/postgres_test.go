package server

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/cinc-project/cinc-server-ng/internal/store"
	"github.com/cinc-project/cinc-server-ng/internal/store/postgres"
)

// testPostgresDSN returns CINC_SERVER_NG_TEST_DB_DSN, skipping if unset --
// so `go test ./...` needs no external services by default, mirroring
// cinc-collector's identical CINC_COLLECTOR_TEST_DB_DSN pattern and this
// repo's own internal/store/postgres package.
func testPostgresDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("CINC_SERVER_NG_TEST_DB_DSN")
	if dsn == "" {
		t.Skip("CINC_SERVER_NG_TEST_DB_DSN not set; skipping postgres integration test")
	}
	return dsn
}

// freshPostgresDSN migrates and truncates the shared test database, so each
// test starts from a clean slate.
func freshPostgresDSN(t *testing.T) string {
	t.Helper()
	dsn := testPostgresDSN(t)
	ctx := context.Background()
	if err := postgres.Migrate(ctx, dsn); err != nil {
		t.Fatalf("migrate test db: %v", err)
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to truncate test db: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `TRUNCATE objects, blobs, orgs`); err != nil {
		t.Fatalf("truncate test db: %v", err)
	}
	return dsn
}

// TestPostgresBackedServerRoundTrip exercises the full HTTP -> api -> postgres
// store path: a node created over HTTP is read back, mirroring
// TestSQLiteBackedServerRoundTrip for the postgres backend.
func TestPostgresBackedServerRoundTrip(t *testing.T) {
	dsn := freshPostgresDSN(t)
	srv := startServer(t, Options{
		Orgs:        []string{"acme"},
		DisableAuth: true,
		Storage:     "postgres",
		DB:          dsn,
	})

	base := srv.URL() + "/organizations/acme/nodes"
	resp, err := http.Post(base, "application/json", strings.NewReader(`{"name":"web01","chef_type":"node"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create node: status %d", resp.StatusCode)
	}

	resp, err = http.Get(base + "/web01")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"web01"`) {
		t.Fatalf("get node from postgres-backed server: status %d body %s", resp.StatusCode, body)
	}
}

// TestPostgresBootstrapRaceIsSafe launches several server.New calls
// concurrently against one fresh, empty postgres database and asserts they
// all succeed with identical bootstrap results -- pinning the exact crash
// the bootstrap advisory lock (postgres.LockBootstrap) exists to prevent:
// without it, two pods racing to create the same org would see the loser's
// ErrConflict propagate out of New as a hard failure.
func TestPostgresBootstrapRaceIsSafe(t *testing.T) {
	dsn := freshPostgresDSN(t)

	const n = 6
	var wg sync.WaitGroup
	servers := make([]*Server, n)
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			servers[i], errs[i] = New(Options{
				Orgs:        []string{"acme"},
				DisableAuth: true,
				Storage:     "postgres",
				DB:          dsn,
			})
		}(i)
	}
	wg.Wait()

	t.Cleanup(func() {
		for _, s := range servers {
			if s != nil {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				_ = s.Stop(ctx)
				cancel()
			}
		}
	})

	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent New[%d]: %v", i, err)
		}
	}

	first := string(servers[0].AdminKey())
	for i, s := range servers {
		if string(s.AdminKey()) != first {
			t.Fatalf("server[%d] admin key diverges from server[0]: two pods generated competing keys", i)
		}
		if string(s.ValidatorKey("acme")) != string(servers[0].ValidatorKey("acme")) {
			t.Fatalf("server[%d] validator key for acme diverges from server[0]", i)
		}
	}
}

// TestPostgresCrossPodCacheSync proves the actual point of this whole
// feature: two independent *Server processes sharing one postgres database,
// simulating two pods behind a load balancer. A node created through one's
// HTTP API becomes visible in the other's *search index* (not just the
// shared store, which is trivially shared by both already) within a bounded
// time, via the NOTIFY-driven replay path.
func TestPostgresCrossPodCacheSync(t *testing.T) {
	dsn := freshPostgresDSN(t)

	a := startServer(t, Options{Orgs: []string{"acme"}, DisableAuth: true, Storage: "postgres", DB: dsn})
	b := startServer(t, Options{Orgs: []string{"acme"}, DisableAuth: true, Storage: "postgres", DB: dsn})

	// Warm b's search index for "node" BEFORE a's write, so the test proves
	// incremental propagation into an already-built cache, not just a lazy
	// cold-build that would trivially see current data regardless of NOTIFY.
	warmResp, err := http.Get(b.URL() + "/organizations/acme/search/node?q=name:nonexistent")
	if err != nil {
		t.Fatalf("warm b's search index: %v", err)
	}
	warmResp.Body.Close()

	createResp, err := http.Post(a.URL()+"/organizations/acme/nodes", "application/json",
		strings.NewReader(`{"name":"web01","chef_type":"node"}`))
	if err != nil {
		t.Fatal(err)
	}
	createResp.Body.Close()
	if createResp.StatusCode != http.StatusCreated {
		t.Fatalf("create node on server a: status %d", createResp.StatusCode)
	}

	searchURL := b.URL() + "/organizations/acme/search/node?q=name:web01"
	deadline := time.Now().Add(10 * time.Second)
	var lastBody string
	var lastStatus int
	for time.Now().Before(deadline) {
		resp, err := http.Get(searchURL)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		lastBody, lastStatus = string(body), resp.StatusCode
		if lastStatus == http.StatusOK && strings.Contains(lastBody, "web01") {
			return // success: server b's already-warm search index saw server a's write
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("server b's search index never saw server a's write within 10s; last response (%d): %s", lastStatus, lastBody)
}

// TestPostgresListenerReconnectResyncs proves the drop-and-rebuild resync
// path on its own: a write lands through a connection entirely independent
// of the running server (standing in for a write missed during a real
// connection outage, which this test cannot easily force from the outside),
// and forcing the same resync the Listener triggers on reconnect is what
// makes the already-warm search index notice it.
func TestPostgresListenerReconnectResyncs(t *testing.T) {
	dsn := freshPostgresDSN(t)

	srv := startServer(t, Options{Orgs: []string{"acme"}, DisableAuth: true, Storage: "postgres", DB: dsn})
	if srv.pgBridge == nil {
		t.Fatal("expected a postgres notify bridge to be wired up")
	}

	// Warm srv's search index before simulating the gap.
	warmResp, err := http.Get(srv.URL() + "/organizations/acme/search/node?q=name:nonexistent")
	if err != nil {
		t.Fatalf("warm search index: %v", err)
	}
	warmResp.Body.Close()

	// A write made through a wholly separate connection -- standing in for
	// one that landed on a peer pod, or on this same pod while its listener
	// happened to be disconnected.
	b, err := postgres.Open(context.Background(), dsn, 2)
	if err != nil {
		t.Fatalf("open second connection: %v", err)
	}
	defer b.Close()
	if err := b.Create("acme", "nodes", "web02", []byte(`{"name":"web02","chef_type":"node"}`), store.Stamp{At: time.Now()}); err != nil {
		t.Fatalf("create node via second connection: %v", err)
	}

	srv.pgBridge.fullResync()

	searchURL := srv.URL() + "/organizations/acme/search/node?q=name:web02"
	resp, err := http.Get(searchURL)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "web02") {
		t.Fatalf("search after fullResync did not see the write made during the simulated gap: status %d body %s", resp.StatusCode, body)
	}
}

// TestPostgresZeroToWorkingClientBootstrap is TestZeroToWorkingClientBootstrap's
// chef-client first contact, against a postgres-backed server. The validator's
// client create used to answer 500 there after creating the client: joining
// the org's "clients" group writes a membership row keyed with NUL bytes
// (internal/api/groupmembers.go), which a Postgres TEXT column rejects. The
// client then had no create permission on nodes, and chef-client failed with
// 403 "missing create permission".
func TestPostgresZeroToWorkingClientBootstrap(t *testing.T) {
	dsn := freshPostgresDSN(t)
	srv := startServer(t, Options{Orgs: []string{"acme"}, EnforceACL: true, Storage: "postgres", DB: dsn})
	base := srv.URL() + "/organizations/acme"

	const node = "node1.example.com"
	clientKey := createClientAndKey(t, srv, base, node)
	mustStatus(t, signedAs(t, node, clientKey, "POST", base+"/nodes", `{"name":"`+node+`"}`), 201)
	mustStatus(t, signedAs(t, node, clientKey, "GET", base+"/nodes/"+node, ""), 200)
	mustStatus(t, signedAs(t, node, clientKey, "PUT", base+"/nodes/"+node, `{"name":"`+node+`","normal":{"k":"v"}}`), 200)

	resp, err := http.DefaultClient.Do(signed(t, srv, "GET", base+"/groups/clients", ""))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"`+node+`"`) {
		t.Fatalf("clients group after registration: status %d body %s", resp.StatusCode, body)
	}
}
