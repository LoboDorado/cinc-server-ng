package postgres

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// Listener subscribes to Channel on one dedicated, unpooled, session-mode
// connection -- never through pgxpool. LISTEN pins a session to one physical
// connection for its whole lifetime, which a transaction-mode connection
// pooler (common in front of HA Postgres) does not guarantee and will
// silently break. Bypassing any such pooler for this one connection is an
// infra prerequisite this package cannot detect or work around, only
// document: route it directly to Postgres, or through a session-mode pooler
// endpoint.
type Listener struct {
	dsn        string
	instanceID string

	events chan Payload
	resync chan struct{}

	connected atomic.Bool
	lastOK    atomic.Int64 // unix nanos of the last successful (re)connect, 0 if never

	cancel context.CancelFunc
	done   chan struct{}
}

// NewListener starts listening in the background immediately; call Close to
// stop. instanceID is compared against every notification's own InstanceID
// so a process never replays its own writes (already applied synchronously
// via the ordinary local store.Watch path -- replaying them again would be
// redundant, if harmless, since every observer a replay reaches is
// idempotent).
func NewListener(dsn, instanceID string) *Listener {
	ctx, cancel := context.WithCancel(context.Background())
	l := &Listener{
		dsn:        dsn,
		instanceID: instanceID,
		events:     make(chan Payload, 256),
		resync:     make(chan struct{}, 1),
		cancel:     cancel,
		done:       make(chan struct{}),
	}
	go l.run(ctx)
	return l
}

// Events delivers a Payload for every peer-originated write this process's
// Listener connection has received. Self-notifications are already filtered
// out.
func (l *Listener) Events() <-chan Payload { return l.events }

// Resync signals once per reconnect (coalescing a burst of rapid reconnects
// into one pending signal if the caller has not consumed the last one yet):
// the caller should drop every derived cache it holds, since a write
// committed by a peer during the gap would otherwise never be noticed --
// nothing else would know to look. Fired the moment a connection loss is
// detected, not after a successful reconnect: while disconnected there is no
// way to know what might have been missed, so the safer, more conservative
// choice is to react to the gap immediately rather than wait for it to close.
func (l *Listener) Resync() <-chan struct{} { return l.resync }

// Connected reports whether the dedicated LISTEN connection is currently up,
// and when it last successfully (re)connected -- the observability the
// design calls for: a LISTEN that never manages to connect at all (e.g. a
// pooler rejects it outright) should be a loud, alertable condition, not
// something a safety net silently papers over indefinitely. See
// server/postgres_notify.go's metric registration.
func (l *Listener) Connected() (ok bool, since time.Time) {
	ok = l.connected.Load()
	if ns := l.lastOK.Load(); ns != 0 {
		since = time.Unix(0, ns)
	}
	return ok, since
}

// Close stops the background goroutine and waits for it to exit.
func (l *Listener) Close() {
	l.cancel()
	<-l.done
}

func (l *Listener) run(ctx context.Context) {
	defer close(l.done)
	const initialBackoff = time.Second
	const maxBackoff = 30 * time.Second
	backoff := initialBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		connectedAt := time.Now()
		err := l.listenOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		l.connected.Store(false)
		if err != nil {
			log.Printf("postgres: LISTEN connection lost, reconnecting: %v", err)
			select {
			case l.resync <- struct{}{}:
			default: // a resync is already pending; one drop-everything is as good as two
			}
		}
		// A connection that lasted a while was healthy; do not let one
		// transient blip's backoff carry over into an unrelated later outage.
		if time.Since(connectedAt) > maxBackoff {
			backoff = initialBackoff
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

// listenOnce opens one dedicated connection, LISTENs, and blocks delivering
// notifications until the connection fails or ctx is cancelled. The bounded
// wait on WaitForNotification, paired with a liveness Ping on every timeout,
// means a silently-wedged connection -- no TCP RST, just nothing arriving --
// is detected and recycled rather than sitting stuck indefinitely, which
// matters because a stalled listener can back up Postgres's shared
// notification queue and start failing other sessions' writes, not just
// stale this one's cache. A timeout alone can't tell a wedged connection
// apart from a merely-quiet one; the Ping actually exercises the wire.
func (l *Listener) listenOnce(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, l.dsn)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, "LISTEN "+Channel); err != nil {
		return err
	}
	l.connected.Store(true)
	l.lastOK.Store(time.Now().UnixNano())

	for {
		waitCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
		n, err := conn.WaitForNotification(waitCtx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil // caller is shutting down; not a real failure
			}
			if errors.Is(err, context.DeadlineExceeded) {
				// No notification arrived, but that alone does not distinguish
				// a healthy, quiet fleet from a connection silently wedged by
				// a NAT/firewall dropping it without ever sending a TCP RST --
				// WaitForNotification would time out identically either way.
				// Ping actually exercises the wire: it fails/times out for a
				// truly-dead connection and returns quickly on a live, merely
				// idle one, so only a real failure here triggers reconnect.
				pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
				err := conn.Ping(pingCtx)
				pingCancel()
				if err != nil {
					if ctx.Err() != nil {
						return nil
					}
					return fmt.Errorf("liveness ping failed: %w", err)
				}
				continue
			}
			return err
		}
		p, ok := decodePayload([]byte(n.Payload))
		if !ok || p.InstanceID == l.instanceID {
			continue
		}
		select {
		case l.events <- p:
		case <-ctx.Done():
			return nil
		}
	}
}
