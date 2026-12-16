// Package postgres is the durable, multi-pod-capable store.Backend backed by
// PostgreSQL via pgx. Unlike internal/store/sqlite, multiple processes may
// share one database concurrently: every write also fires a Postgres NOTIFY
// (see notify.go) so peers can keep their own derived in-memory indexes
// (search, group membership) current -- see Listener, and the server
// package's notify bridge, for the other half of that.
//
// The LISTEN side of this requires one dedicated connection per process that
// bypasses any transaction-mode connection pooler in front of Postgres: LISTEN
// pins a session to one physical connection for its whole lifetime, which a
// transaction-mode pooler does not guarantee. This package cannot detect a
// pooler silently breaking that, only document it -- see Listener's doc
// comment.
package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/cinc-project/cinc-server-ng/internal/store"
)

// Backend is a PostgreSQL-backed store.Backend. It is safe for concurrent use
// by multiple goroutines within one process (the interface's own
// requirement), and -- unlike sqlite -- by multiple processes sharing one
// database.
type Backend struct {
	pool *pgxpool.Pool
	tx   pgx.Tx // non-nil only on the view withWriteTx/Tx hands to fn

	// instanceID tags every NOTIFY this process sends, so a Listener sharing
	// this same process's writes can recognize and skip them: they were
	// already applied synchronously via the ordinary local store.Watch path,
	// so replaying them again would be redundant (if harmless -- every
	// observer a replay reaches is idempotent).
	instanceID string
}

// querier is the subset of *pgxpool.Pool / pgx.Tx the data methods use, so
// the same method bodies run either directly against the pool or inside a
// transaction -- mirrors internal/store/sqlite's querier.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func (b *Backend) q() querier {
	if b.tx != nil {
		return b.tx
	}
	return b.pool
}

// Open connects to Postgres and verifies the schema is already migrated.
// Deliberately no retry-with-backoff loop (unlike cinc-collector's own
// Postgres client): fail once, fast, bounded by a 10s ping timeout, and let
// the orchestrator's restart policy retry the pod -- a long blocking retry
// inside server.New would look like a hung startup probe to kubelet.
func Open(ctx context.Context, dsn string, maxConns int32) (*Backend, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres: parse dsn: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: connect: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping: %w", err)
	}
	b := &Backend{pool: pool, instanceID: randomInstanceID()}
	if err := b.checkSchemaVersion(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return b, nil
}

// InstanceID identifies this process's writes in the NOTIFY stream (see
// notify.go and Listener), so a Listener can recognize and skip its own
// process's writes -- they were already applied synchronously via the
// ordinary local store.Watch path.
func (b *Backend) InstanceID() string { return b.instanceID }

func randomInstanceID() string {
	buf := make([]byte, 8)
	_, _ = rand.Read(buf) // crypto/rand.Read never errors on a live io.Reader in practice; a zero ID would just cost one redundant self-replay, not a correctness bug
	return hex.EncodeToString(buf)
}

// checkSchemaVersion refuses to serve against an unmigrated, behind, or
// (binary too old) ahead database, with a clear, actionable error --
// mirroring sqlite's applyMigrations rejection, but as a check rather than
// an auto-migration: see migrate.go for why this backend never migrates
// automatically.
func (b *Backend) checkSchemaVersion(ctx context.Context) error {
	v, err := schemaVersion(ctx, b.pool)
	if err != nil {
		return fmt.Errorf("postgres: check schema version: %w", err)
	}
	last := latestVersion()
	switch {
	case v == 0:
		return errors.New(`postgres database is unmigrated; run "cinc-server-ng migrate --storage postgres --db ..." first`)
	case v < last:
		return fmt.Errorf("postgres database is at schema version %d, behind this binary's %d; run \"cinc-server-ng migrate --storage postgres --db ...\"", v, last)
	case v > last:
		return fmt.Errorf("postgres database is at schema version %d, ahead of this binary's %d; upgrade the binary", v, last)
	}
	return nil
}

// Close releases the connection pool. It does not close any Listener handed
// out separately (see NewListener): the Listener owns its own dedicated
// connection, independent of this pool's lifecycle.
func (b *Backend) Close() error {
	b.pool.Close()
	return nil
}

// withWriteTx runs fn against a Backend bound to a transaction: the one
// already open if b is itself inside a transaction (so the caller just gains
// more statements, deferring their NOTIFYs to its own eventual commit --
// Postgres handles that natively), or a fresh one-shot transaction otherwise,
// committed when fn returns nil and rolled back otherwise.
func (b *Backend) withWriteTx(ctx context.Context, fn func(w *Backend) error) error {
	if b.tx != nil {
		return fn(b)
	}
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return err
	}
	if err := fn(&Backend{tx: tx, instanceID: b.instanceID}); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return tx.Commit(ctx)
}

// notify fires a NOTIFY on Channel for one object write, as part of whatever
// transaction w.q() currently is -- Postgres defers delivery to that
// transaction's real commit and collapses duplicate (channel, payload) pairs
// within it automatically, matching store.Watch's own documented
// transaction-buffering contract with zero Go-level buffering needed here.
func (b *Backend) notify(ctx context.Context, p Payload) error {
	data, ok := encodePayload(b.instanceID, p)
	if !ok {
		// Too large to fit a single NOTIFY payload. The write itself is still
		// durable; it just is not incrementally propagated to peers until
		// some other trigger (an org delete, a restart, the watermark safety
		// net) picks it up.
		return nil
	}
	_, err := b.q().Exec(ctx, `SELECT pg_notify($1, $2)`, Channel, string(data))
	return err
}

const (
	sqlObjGet    = `SELECT body FROM objects WHERE org=$1 AND collection=$2 AND key=$3`
	sqlObjPut    = `INSERT INTO objects(org,collection,key,body,created_at,updated_at,updated_by) VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (org,collection,key) DO UPDATE SET body=excluded.body, updated_at=excluded.updated_at, updated_by=excluded.updated_by`
	sqlObjCreate = `INSERT INTO objects(org,collection,key,body,created_at,updated_at,updated_by) VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (org,collection,key) DO NOTHING`
	sqlObjDelete = `DELETE FROM objects WHERE org=$1 AND collection=$2 AND key=$3`
	sqlObjMeta   = `SELECT created_at, updated_at, updated_by FROM objects WHERE org=$1 AND collection=$2 AND key=$3`

	sqlBlobGet    = `SELECT content FROM blobs WHERE org=$1 AND checksum=$2`
	sqlBlobPut    = `INSERT INTO blobs(org,checksum,content) VALUES ($1,$2,$3) ON CONFLICT (org,checksum) DO UPDATE SET content=excluded.content`
	sqlBlobHas    = `SELECT 1 FROM blobs WHERE org=$1 AND checksum=$2`
	sqlBlobDelete = `DELETE FROM blobs WHERE org=$1 AND checksum=$2`
)

func (b *Backend) Get(org, coll, key string) ([]byte, bool, error) {
	ctx := context.Background()
	var body []byte
	err := b.q().QueryRow(ctx, sqlObjGet, encodeText(org), encodeText(coll), encodeText(key)).Scan(&body)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return body, true, nil
}

func (b *Backend) Put(org, coll, key string, val []byte, st store.Stamp) error {
	ctx := context.Background()
	at, by := nanos(st.At), text(st.By)
	return b.withWriteTx(ctx, func(w *Backend) error {
		if _, err := w.q().Exec(ctx, sqlObjPut, encodeText(org), encodeText(coll), encodeText(key), val, at, at, by); err != nil {
			return err
		}
		return w.notify(ctx, Payload{Org: org, Collection: coll, Key: key})
	})
}

func (b *Backend) Create(org, coll, key string, val []byte, st store.Stamp) error {
	ctx := context.Background()
	at, by := nanos(st.At), text(st.By)
	return b.withWriteTx(ctx, func(w *Backend) error {
		tag, err := w.q().Exec(ctx, sqlObjCreate, encodeText(org), encodeText(coll), encodeText(key), val, at, at, by)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return store.ErrConflict
		}
		return w.notify(ctx, Payload{Org: org, Collection: coll, Key: key})
	})
}

func (b *Backend) Meta(org, coll, key string) (store.Meta, bool, error) {
	ctx := context.Background()
	var created, updated *int64
	var by *string
	err := b.q().QueryRow(ctx, sqlObjMeta, encodeText(org), encodeText(coll), encodeText(key)).Scan(&created, &updated, &by)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Meta{}, false, nil
	}
	if err != nil {
		return store.Meta{}, false, err
	}
	m := store.Meta{CreatedAt: fromNanos(created), UpdatedAt: fromNanos(updated)}
	if by != nil {
		m.UpdatedBy = *by
	}
	return m, true, nil
}

func (b *Backend) SetMeta(org, coll, key string, m store.Meta) error {
	ctx := context.Background()
	return b.withWriteTx(ctx, func(w *Backend) error {
		tag, err := w.q().Exec(ctx,
			`UPDATE objects SET created_at=$1, updated_at=$2, updated_by=$3 WHERE org=$4 AND collection=$5 AND key=$6`,
			nanos(m.CreatedAt), nanos(m.UpdatedAt), text(m.UpdatedBy), encodeText(org), encodeText(coll), encodeText(key))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return store.ErrNotFound
		}
		// No NOTIFY: SetMeta never changes the body, and no derived index
		// (search, group membership) reads Meta.
		return nil
	})
}

func (b *Backend) Delete(org, coll, key string) ([]byte, bool, error) {
	ctx := context.Background()
	var old []byte
	var existed bool
	err := b.withWriteTx(ctx, func(w *Backend) error {
		o, ok, err := w.Get(org, coll, key)
		if err != nil || !ok {
			return err
		}
		if _, err := w.q().Exec(ctx, sqlObjDelete, encodeText(org), encodeText(coll), encodeText(key)); err != nil {
			return err
		}
		old, existed = o, true
		return w.notify(ctx, Payload{Org: org, Collection: coll, Key: key, Deleted: true})
	})
	return old, existed, err
}

func (b *Backend) Keys(org, coll string) ([]string, error) {
	ctx := context.Background()
	rows, err := b.q().Query(ctx, `SELECT key FROM objects WHERE org=$1 AND collection=$2 ORDER BY key`, encodeText(org), encodeText(coll))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return nil, err
		}
		keys = append(keys, decodeText(k))
	}
	return keys, rows.Err()
}

func (b *Backend) Range(org, coll string, fn func(key string, raw []byte) bool) error {
	ctx := context.Background()
	rows, err := b.q().Query(ctx, `SELECT key, body FROM objects WHERE org=$1 AND collection=$2 ORDER BY key`, encodeText(org), encodeText(coll))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var body []byte
		if err := rows.Scan(&k, &body); err != nil {
			return err
		}
		if !fn(decodeText(k), body) {
			return nil
		}
	}
	return rows.Err()
}

func (b *Backend) Collections(org string) ([]string, error) {
	ctx := context.Background()
	rows, err := b.q().Query(ctx, `SELECT DISTINCT collection FROM objects WHERE org=$1 ORDER BY collection`, encodeText(org))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var colls []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, err
		}
		colls = append(colls, decodeText(c))
	}
	return colls, rows.Err()
}

func (b *Backend) PutBlob(org, checksum string, data []byte) error {
	ctx := context.Background()
	// No NOTIFY: blob writes are not part of the event/generation stream for
	// any backend (see internal/store/store.go's PutBlob/DeleteBlob) -- no
	// derived index reacts to blob content.
	return b.withWriteTx(ctx, func(w *Backend) error {
		_, err := w.q().Exec(ctx, sqlBlobPut, encodeText(org), encodeText(checksum), data)
		return err
	})
}

func (b *Backend) Blob(org, checksum string) ([]byte, bool, error) {
	ctx := context.Background()
	var content []byte
	err := b.q().QueryRow(ctx, sqlBlobGet, encodeText(org), encodeText(checksum)).Scan(&content)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return content, true, nil
}

func (b *Backend) HasBlob(org, checksum string) (bool, error) {
	ctx := context.Background()
	var one int
	err := b.q().QueryRow(ctx, sqlBlobHas, encodeText(org), encodeText(checksum)).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (b *Backend) DeleteBlob(org, checksum string) error {
	ctx := context.Background()
	return b.withWriteTx(ctx, func(w *Backend) error {
		_, err := w.q().Exec(ctx, sqlBlobDelete, encodeText(org), encodeText(checksum))
		return err
	})
}

func (b *Backend) CreateOrg(name string) error {
	ctx := context.Background()
	return b.withWriteTx(ctx, func(w *Backend) error {
		tag, err := w.q().Exec(ctx, `INSERT INTO orgs(name) VALUES ($1) ON CONFLICT (name) DO NOTHING`, encodeText(name))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return store.ErrConflict
		}
		// No NOTIFY: creating an empty org has nothing for any derived index
		// to react to (store.go's Store.CreateOrg emits nothing locally
		// either).
		return nil
	})
}

func (b *Backend) DeleteOrg(name string) (bool, error) {
	ctx := context.Background()
	var existed bool
	err := b.withWriteTx(ctx, func(w *Backend) error {
		tag, err := w.q().Exec(ctx, `DELETE FROM orgs WHERE name=$1`, encodeText(name))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			existed = false
			return nil
		}
		if _, err := w.q().Exec(ctx, `DELETE FROM objects WHERE org=$1`, encodeText(name)); err != nil {
			return err
		}
		if _, err := w.q().Exec(ctx, `DELETE FROM blobs WHERE org=$1`, encodeText(name)); err != nil {
			return err
		}
		existed = true
		// Matches store.go's Store.DeleteOrg, which emits Event{Org: name,
		// Deleted: true} locally (empty Collection): a NOTIFY with the same
		// shape tells peers to drop every index they hold for this org, not
		// just one document's worth.
		return w.notify(ctx, Payload{Org: name, Deleted: true})
	})
	return existed, err
}

func (b *Backend) ListOrgs() ([]string, error) {
	ctx := context.Background()
	rows, err := b.q().Query(ctx, `SELECT name FROM orgs ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		names = append(names, decodeText(n))
	}
	return names, rows.Err()
}

func (b *Backend) HasOrg(name string) (bool, error) {
	ctx := context.Background()
	var one int
	err := b.q().QueryRow(ctx, `SELECT 1 FROM orgs WHERE name=$1`, encodeText(name)).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// Tx runs fn inside a single Postgres transaction: returning nil commits,
// returning a non-nil error rolls back and propagates it. Every NOTIFY any
// write inside fn issues rides this same transaction and is deferred by
// Postgres to its real commit automatically -- unlike the memory backend's
// Tx, no Go-level event buffering is needed here. Must not be entered
// recursively (the interface's own documented contract).
func (b *Backend) Tx(fn func(tx store.Backend) error) error {
	ctx := context.Background()
	pgTx, err := b.pool.Begin(ctx)
	if err != nil {
		return err
	}
	if err := fn(&Backend{tx: pgTx, instanceID: b.instanceID}); err != nil {
		_ = pgTx.Rollback(ctx)
		return err
	}
	return pgTx.Commit(ctx)
}

// MaxUpdatedAt reports the newest Stamp.At recorded for any object in
// org/coll, or ok=false if the collection is empty. Used by the server
// package's watermark-based safety net (see server/postgres_notify.go) to
// detect drift cheaply -- an indexed MAX(updated_at) lookup, never a
// rebuild -- when the NOTIFY path has gone silent.
func (b *Backend) MaxUpdatedAt(ctx context.Context, org, coll string) (time.Time, bool, error) {
	var n *int64
	err := b.q().QueryRow(ctx, `SELECT max(updated_at) FROM objects WHERE org=$1 AND collection=$2`, encodeText(org), encodeText(coll)).Scan(&n)
	if err != nil {
		return time.Time{}, false, err
	}
	if n == nil {
		return time.Time{}, false, nil
	}
	return fromNanos(n), true, nil
}

// LockBootstrap is the pg_advisory_xact_lock id server.New holds for its
// entire bootstrap sequence against a postgres-backed store, so two pods
// booting concurrently against an empty database serialize rather than race
// on admin/validator key generation and org creation (see WithAdvisoryLock).
const LockBootstrap int64 = 0x63696e635f626f // "cinc_bo", 7 bytes so it fits int64; arbitrary and stable once shipped

// WithAdvisoryLock runs fn with a Postgres transaction-scoped advisory lock
// held for id: pg_advisory_xact_lock ties the lock to this one transaction's
// Begin/Commit, so it is always acquired and released on the same physical
// connection regardless of pooling -- the classic advisory-lock-with-pooling
// pitfall a plain session-scoped lock/unlock pair would risk.
func (b *Backend) WithAdvisoryLock(ctx context.Context, id int64, fn func() error) error {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("postgres: begin advisory lock tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op once committed below
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, id); err != nil {
		return fmt.Errorf("postgres: acquire advisory lock %d: %w", id, err)
	}
	fnErr := fn()
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("postgres: release advisory lock %d: %w", id, err)
	}
	return fnErr
}

var (
	// kvPassword matches a keyword/value DSN's password, quoted or bare.
	kvPassword = regexp.MustCompile(`(?i)\bpassword\s*=\s*('(?:[^'\\]|\\.)*'|\S+)`)
	// uriUserinfo matches everything between "scheme://" and the last '@'.
	uriUserinfo = regexp.MustCompile(`^([A-Za-z][A-Za-z0-9+.-]*://).*@`)
	// uriQueryPassword matches a "password=" URI query parameter's value.
	uriQueryPassword = regexp.MustCompile(`(?i)([?&]password=)[^&#]*`)
)

// RedactDSN removes every password from dsn, for logging: printing a
// postgres DSN raw (as sqlite's file path is printed today) would leak it
// into stdout/logs. It handles both DSN forms pgx accepts -- URI (password
// in the userinfo or a "password" query parameter) and keyword/value
// ("host=... password=...") -- and a URI that net/url cannot parse, which
// is exactly what an unencoded '?', '#', '/' or ']' in a password produces.
// That last case blanks the whole userinfo, since where it ends can't be
// trusted. A dsn with no password comes back unchanged.
func RedactDSN(dsn string) string {
	if !strings.Contains(dsn, "://") {
		return kvPassword.ReplaceAllString(dsn, "password=xxxxx")
	}
	u, err := url.Parse(dsn)
	if err != nil {
		dsn = uriUserinfo.ReplaceAllString(dsn, "${1}xxxxx@")
		return uriQueryPassword.ReplaceAllString(dsn, "${1}xxxxx")
	}
	changed := false
	if u.User != nil {
		if _, hasPassword := u.User.Password(); hasPassword {
			u.User = url.User(u.User.Username())
			changed = true
		}
	}
	if q := u.Query(); q.Has("password") {
		q.Set("password", "xxxxx")
		u.RawQuery = q.Encode()
		changed = true
	}
	if !changed {
		return dsn
	}
	return u.String()
}

// nanos stores t as UTC Unix nanoseconds, and the zero time (unknown) as
// NULL -- mirrors internal/store/sqlite's identical helper.
func nanos(t time.Time) *int64 {
	if t.IsZero() {
		return nil
	}
	n := t.UnixNano()
	return &n
}

func fromNanos(n *int64) time.Time {
	if n == nil {
		return time.Time{}
	}
	return time.Unix(0, *n).UTC()
}

// text stores an empty actor as NULL.
func text(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
