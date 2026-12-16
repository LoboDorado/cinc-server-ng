package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// A migration is a single, ordered, forward-only schema change, mirroring
// internal/store/sqlite's engine (docs/specs/2026-06-29-schema-migration-
// engine-design.md: "a future Postgres backend gets its own list; the
// Backend interface is unchanged"). The migrations list is APPEND-ONLY: once
// a version ships, its up func is a historical fact some database has
// already run, so it must never be edited -- fix mistakes by adding a new
// migration.
type migration struct {
	version int
	name    string
	up      func(ctx context.Context, tx pgx.Tx) error
}

// migrations is the ordered, append-only schema history.
//
// org/collection/key/checksum/name all get COLLATE "C" so Postgres's
// ORDER BY matches Go's sort.Strings byte-wise comparison exactly --
// required for internal/store/backendtest's SortOrderFidelity test, which
// includes non-ASCII keys. This is reasoned from Postgres's documented
// COLLATE "C" semantics (byte-wise comparison on the stored encoding), not
// yet spiked against a real instance -- TestConformance (postgres_test.go)
// exercises exactly this once CINC_SERVER_NG_TEST_DB_DSN points at one; do
// that before trusting it. If it is ever found to diverge (e.g. a database
// created with a non-UTF8 encoding), the unconditionally-correct fallback is
// typing these columns BYTEA instead of TEXT, at the cost of psql
// readability.
//
// The index on (org, collection, updated_at) exists for the server
// package's watermark-based cross-pod safety net (see Backend.MaxUpdatedAt):
// at fleet scale that query must stay an index lookup, never a scan.
var migrations = []migration{
	{
		version: 1,
		name:    "initial schema",
		up: func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `
CREATE TABLE objects (
  org TEXT COLLATE "C" NOT NULL,
  collection TEXT COLLATE "C" NOT NULL,
  key TEXT COLLATE "C" NOT NULL,
  body BYTEA NOT NULL,
  created_at BIGINT,
  updated_at BIGINT,
  updated_by TEXT,
  PRIMARY KEY (org, collection, key)
);
CREATE INDEX objects_org_coll_updated_at ON objects (org, collection, updated_at);
CREATE TABLE blobs (
  org TEXT COLLATE "C" NOT NULL,
  checksum TEXT COLLATE "C" NOT NULL,
  content BYTEA NOT NULL,
  PRIMARY KEY (org, checksum)
);
CREATE TABLE orgs (name TEXT COLLATE "C" PRIMARY KEY);
`)
			return err
		},
	},
}

func latestVersion() int {
	if len(migrations) == 0 {
		return 0
	}
	return migrations[len(migrations)-1].version
}

// lockMigrate is the pg_advisory_lock id guarding Migrate, distinct from
// LockBootstrap (postgres.go) since migration runs from a separate CLI path,
// never from server.New.
const lockMigrate int64 = 0x63696e635f6d69 // "cinc_mi", 7 bytes so it fits int64; arbitrary and stable once shipped, distinct from LockBootstrap

// Migrate applies every pending migration against dsn. Run as the explicit
// `cinc-server-ng migrate` step, never automatically at server boot (unlike
// sqlite.Open, whose auto-migrate-on-every-boot behavior is untouched): with
// N pods starting concurrently against a shared database, auto-migrating
// would race -- the same reasoning cinc-collector's own `migrate` verb
// documents for its identical problem.
func Migrate(ctx context.Context, dsn string) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("postgres: connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockMigrate); err != nil {
		return fmt.Errorf("postgres: acquire migration lock: %w", err)
	}
	defer func() { _, _ = conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, lockMigrate) }()

	return applyMigrations(ctx, conn)
}

// Version reports the database's current schema version (0 if unmigrated).
func Version(ctx context.Context, dsn string) (int, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return 0, fmt.Errorf("postgres: connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	return schemaVersion(ctx, conn)
}

// schemaVersion reads the highest applied migration version, treating a
// missing schema_migrations table (undefined_table, 42P01) the same as an
// unmigrated database (version 0) rather than an error -- the table is only
// guaranteed to exist once applyMigrations has run at least once.
func schemaVersion(ctx context.Context, q querier) (int, error) {
	var v int
	err := q.QueryRow(ctx, `SELECT COALESCE(MAX(version),0) FROM schema_migrations`).Scan(&v)
	if err == nil {
		return v, nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		return 0, nil
	}
	return 0, err
}

// applyMigrations runs every migration in the package's migrations list
// whose version exceeds the database's recorded version, in order, each
// inside its own transaction -- structurally identical to
// internal/store/sqlite's applyMigrations, Postgres dialect.
func applyMigrations(ctx context.Context, conn *pgx.Conn) error {
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY)`); err != nil {
		return fmt.Errorf("schema_migrations: %w", err)
	}
	current, err := schemaVersion(ctx, conn)
	if err != nil {
		return err
	}
	last := latestVersion()
	if current > last {
		return fmt.Errorf("database schema is version %d but this cinc-server-ng only knows up to %d; upgrade the binary", current, last)
	}
	for _, m := range migrations {
		if m.version <= current {
			continue
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		if err := m.up(ctx, tx); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("migration %d (%s): %w", m.version, m.name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ($1)`, m.version); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("record migration %d: %w", m.version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}
