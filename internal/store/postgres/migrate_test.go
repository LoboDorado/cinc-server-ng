package postgres

import (
	"context"
	"sync"
	"testing"
)

// TestMigrateAppliesSchema proves a fresh database ends at the latest known
// version, and a database already at that version is untouched (reopening
// migrate is idempotent, mirroring sqlite's TestReopenIsIdempotent).
func TestMigrateAppliesSchema(t *testing.T) {
	dsn := testDSN(t)
	ctx := context.Background()

	if err := Migrate(ctx, dsn); err != nil {
		t.Fatalf("first Migrate: %v", err)
	}
	v, err := Version(ctx, dsn)
	if err != nil {
		t.Fatalf("Version: %v", err)
	}
	if v != latestVersion() {
		t.Fatalf("Version after Migrate = %d, want %d", v, latestVersion())
	}

	if err := Migrate(ctx, dsn); err != nil {
		t.Fatalf("second Migrate (should be a no-op): %v", err)
	}
	v2, err := Version(ctx, dsn)
	if err != nil {
		t.Fatalf("Version: %v", err)
	}
	if v2 != v {
		t.Fatalf("Version changed on a reopen: %d -> %d", v, v2)
	}
}

// TestConcurrentMigrateIsSafe proves N pods calling Migrate concurrently
// against the same fresh database converge to one clean result rather than
// racing each other's DDL -- the test that actually proves the migration
// lock (lockMigrate) works, not just that it exists.
func TestConcurrentMigrateIsSafe(t *testing.T) {
	dsn := testDSN(t)
	ctx := context.Background()

	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = Migrate(ctx, dsn)
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent Migrate[%d]: %v", i, err)
		}
	}
	v, err := Version(ctx, dsn)
	if err != nil {
		t.Fatalf("Version: %v", err)
	}
	if v != latestVersion() {
		t.Fatalf("Version after concurrent Migrate = %d, want %d", v, latestVersion())
	}
}
