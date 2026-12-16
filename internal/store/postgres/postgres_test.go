package postgres

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cinc-project/cinc-server-ng/internal/store"
	"github.com/cinc-project/cinc-server-ng/internal/store/backendtest"
)

// testDSN returns CINC_SERVER_NG_TEST_DB_DSN, skipping if unset -- so `go
// test ./...` needs no external services by default, mirroring
// cinc-collector's identical CINC_COLLECTOR_TEST_DB_DSN pattern exactly.
func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("CINC_SERVER_NG_TEST_DB_DSN")
	if dsn == "" {
		t.Skip("CINC_SERVER_NG_TEST_DB_DSN not set; skipping postgres integration test")
	}
	return dsn
}

// newTestBackend opens a fresh, migrated, empty Backend against the shared
// test database (truncated first, since backendtest.Run calls this once per
// sub-test against one database, sequentially).
func newTestBackend(t *testing.T) store.Backend {
	t.Helper()
	dsn := testDSN(t)
	ctx := context.Background()
	if err := Migrate(ctx, dsn); err != nil {
		t.Fatalf("migrate test db: %v", err)
	}
	b, err := Open(ctx, dsn, 4)
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	if _, err := b.pool.Exec(ctx, `TRUNCATE objects, blobs, orgs`); err != nil {
		t.Fatalf("truncate test db: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// TestConformance holds the postgres backend to the exact same contract as
// memory and sqlite -- the fixed acceptance bar for any store.Backend,
// unmodified.
func TestConformance(t *testing.T) {
	backendtest.Run(t, newTestBackend)
}

// TestNotifyFiresOnWrite proves a write actually publishes a NOTIFY carrying
// enough to locate the changed object -- the publish half of the cross-pod
// cache sync story (the subscribe half is Listener, exercised at the server
// package level once a listener exists to observe it).
func TestNotifyFiresOnWrite(t *testing.T) {
	dsn := testDSN(t)
	b := newTestBackend(t).(*Backend)

	l := NewListener(dsn, "someone-else")
	defer l.Close()
	// Give the dedicated LISTEN connection time to establish before writing,
	// so the notification is not sent before anyone is listening.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if ok, _ := l.Connected(); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("listener never connected")
		}
		time.Sleep(50 * time.Millisecond)
	}

	if err := b.Create("acme", "nodes", "web01", []byte(`{"name":"web01"}`), store.Stamp{}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	select {
	case p := <-l.Events():
		if p.Org != "acme" || p.Collection != "nodes" || p.Key != "web01" || p.Deleted {
			t.Fatalf("unexpected payload: %+v", p)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no NOTIFY received for Create")
	}
}

// TestNotifySelfFiltered proves a Listener sharing its process's own
// instanceID never sees its own writes -- they were already applied
// synchronously via the ordinary local store.Watch path.
func TestNotifySelfFiltered(t *testing.T) {
	dsn := testDSN(t)
	b := newTestBackend(t).(*Backend)

	l := NewListener(dsn, b.InstanceID())
	defer l.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if ok, _ := l.Connected(); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("listener never connected")
		}
		time.Sleep(50 * time.Millisecond)
	}

	if err := b.Put("acme", "nodes", "web01", []byte(`{}`), store.Stamp{}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// A second, distinguishable write from a different instance, so the test
	// can tell "correctly filtered" apart from "listener never worked at
	// all" -- it must be the only one delivered.
	other := &Backend{pool: b.pool, instanceID: "someone-else"}
	if err := other.Put("acme", "nodes", "web02", []byte(`{}`), store.Stamp{}); err != nil {
		t.Fatalf("Put (other instance): %v", err)
	}

	select {
	case p := <-l.Events():
		if p.Key != "web02" {
			t.Fatalf("expected only the other instance's write, got %+v", p)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no NOTIFY received for the other instance's write")
	}
}

// TestMaxUpdatedAt exercises the watermark-safety-net query directly.
func TestMaxUpdatedAt(t *testing.T) {
	ctx := context.Background()
	b := newTestBackend(t).(*Backend)

	if _, _, err := b.MaxUpdatedAt(ctx, "acme", "nodes"); err != nil {
		t.Fatalf("MaxUpdatedAt on empty collection: %v", err)
	}
	if _, found, err := b.MaxUpdatedAt(ctx, "acme", "nodes"); err != nil || found {
		t.Fatalf("MaxUpdatedAt on empty collection: found=%v err=%v", found, err)
	}

	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	if err := b.Put("acme", "nodes", "a", []byte(`{}`), store.Stamp{At: t1}); err != nil {
		t.Fatal(err)
	}
	if err := b.Put("acme", "nodes", "b", []byte(`{}`), store.Stamp{At: t2}); err != nil {
		t.Fatal(err)
	}
	max, found, err := b.MaxUpdatedAt(ctx, "acme", "nodes")
	if err != nil || !found || !max.Equal(t2) {
		t.Fatalf("MaxUpdatedAt: got %v found=%v err=%v, want %v", max, found, err, t2)
	}
}

// TestRedactDSN confirms a password embedded in a URI-form DSN never comes
// back out of RedactDSN.
func TestRedactDSN(t *testing.T) {
	got := RedactDSN("postgres://app:s3cret@db.example.com:5432/cinc?sslmode=require")
	if got == "" {
		t.Fatal("RedactDSN returned empty string")
	}
	if strings.Contains(got, "s3cret") {
		t.Fatalf("RedactDSN leaked the password: %q", got)
	}
	if !strings.Contains(got, "app@") {
		t.Fatalf("RedactDSN dropped the username too: %q", got)
	}
}

// TestRedactDSNOtherForms covers the DSN shapes net/url cannot hand back a
// clean password for: these must still never echo the password, since the
// result goes straight into startup logs and error messages.
func TestRedactDSNOtherForms(t *testing.T) {
	cases := []struct {
		name, dsn string
		secrets   []string
	}{
		// An unencoded '?' ends the authority early, so url.Parse fails.
		{"unencoded specials in password", "postgres://app:pa?ss]wd@db.example.com:5432/cinc?sslmode=require", []string{"pa?ss]wd", "ss]wd"}},
		{"password as a URI query param", "postgres://app@db.example.com/cinc?password=s3cret&sslmode=require", []string{"s3cret"}},
		{"keyword/value", "host=db.example.com port=5432 dbname=cinc user=app password=s3cret sslmode=require", []string{"s3cret"}},
		{"keyword/value, quoted", "host=db.example.com user=app password='s3 cr\\'et' dbname=cinc", []string{"s3", "cr\\'et"}},
		{"keyword/value, spaced", "host=db.example.com user=app password = s3cret dbname=cinc", []string{"s3cret"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := RedactDSN(tc.dsn)
			if got == "" {
				t.Fatal("RedactDSN returned empty string")
			}
			for _, s := range tc.secrets {
				if strings.Contains(got, s) {
					t.Fatalf("RedactDSN leaked %q: %q", s, got)
				}
			}
			if !strings.Contains(got, "db.example.com") {
				t.Fatalf("RedactDSN dropped the host, which is what makes the log line useful: %q", got)
			}
		})
	}
}
