package server

import (
	"context"
	"sync"
	"time"

	"github.com/cinc-project/cinc-server-ng/internal/api"
	"github.com/cinc-project/cinc-server-ng/internal/metrics"
	"github.com/cinc-project/cinc-server-ng/internal/store"
	"github.com/cinc-project/cinc-server-ng/internal/store/postgres"
)

// notifyBridge is the cross-pod half of the postgres backend: it turns a
// peer's Postgres NOTIFY into the same store.Event shape a local write
// already produces, and runs the watermark-based safety net that bounds
// worst-case staleness even if NOTIFY never worked at all in a given
// environment (a transaction-mode pooler silently breaking LISTEN, say).
// See cinc-server-ng's Postgres backend design notes for the full reasoning.
type notifyBridge struct {
	listener *postgres.Listener
	backend  *postgres.Backend
	api      *api.API
	users    *userNames
	store    *store.Store

	mu               sync.Mutex
	searchWatermarks map[string]time.Time // keyed by org+"\x00"+collection
	groupWatermarks  map[string]time.Time // keyed by org

	cancel context.CancelFunc
	done   chan struct{}
}

// watermarkInterval is how often the safety-net check runs, independent of
// the Listener's own connection state. It must stay cheap at fleet scale: it
// only ever reads an indexed MAX(updated_at) per already-warm collection,
// never rebuilds anything unless a mismatch is actually found.
const watermarkInterval = 30 * time.Second

// newNotifyBridge starts the bridge in the background; call close to stop
// it. dsn must be the same connection string the server was given for
// --db: the Listener dials its own dedicated connection with it.
func newNotifyBridge(dsn string, pb *postgres.Backend, a *api.API, users *userNames, st *store.Store) *notifyBridge {
	ctx, cancel := context.WithCancel(context.Background())
	br := &notifyBridge{
		listener:         postgres.NewListener(dsn, pb.InstanceID()),
		backend:          pb,
		api:              a,
		users:            users,
		store:            st,
		searchWatermarks: map[string]time.Time{},
		groupWatermarks:  map[string]time.Time{},
		cancel:           cancel,
		done:             make(chan struct{}),
	}
	go br.run(ctx)
	return br
}

func (br *notifyBridge) run(ctx context.Context) {
	defer close(br.done)
	ticker := time.NewTicker(watermarkInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case p := <-br.listener.Events():
			br.replay(p)
		case <-br.listener.Resync():
			br.fullResync()
		case <-ticker.C:
			br.checkWatermarks(ctx)
		}
	}
}

func (br *notifyBridge) close() {
	br.cancel()
	br.listener.Close()
	<-br.done
}

// orgHandle resolves a NOTIFY payload's org name to a store handle, treating
// "" as the global space the way every other org-scoped lookup in this
// package does (Store.Org("") would look for a named org called "", which
// never exists -- the global space is reached only via Store.Global()).
func (br *notifyBridge) orgHandle(name string) (*store.Org, bool, error) {
	if name == "" {
		return br.store.Global(), true, nil
	}
	return br.store.Org(name)
}

// replay turns one peer-originated NOTIFY payload into a store.Event and
// applies it through api.ReplayRemoteEvent (and, for the global users
// collection, userNames.observe directly, mirroring how a local write
// reaches both).
func (br *notifyBridge) replay(p postgres.Payload) {
	if p.Collection == "" && p.Deleted {
		// Mirrors store.go's Store.DeleteOrg, which emits exactly this event
		// shape locally: a whole org was dropped on a peer.
		br.api.ReplayRemoteEvent(store.Event{Org: p.Org, Deleted: true})
		return
	}
	org, ok, err := br.orgHandle(p.Org)
	if err != nil || !ok {
		return // org vanished, or a transient lookup error -- a later write or the watermark safety net will catch up
	}
	ev := store.Event{Org: p.Org, Collection: p.Collection, Key: p.Key}
	switch {
	case p.Deleted:
		ev.Deleted = true
	default:
		// The NOTIFY payload cannot carry the document body (far too small),
		// so re-fetch the current value. Event.Deleted is always derived
		// from this live result, never copied from the payload's own flag:
		// a genuine read error leaves the cache untouched rather than
		// guessing either way (a wrong guess could resurrect a since-deleted
		// entry, or spuriously evict a still-valid one); "not found" means a
		// delete raced ahead of this notification, which is a real Deleted.
		raw, found, err := org.Get(p.Collection, p.Key)
		switch {
		case err != nil:
			return
		case !found:
			ev.Deleted = true
		default:
			ev.Value = raw
		}
	}
	br.api.ReplayRemoteEvent(ev)
	if p.Org == "" && p.Collection == "users" {
		br.users.observe(ev)
	}
}

// fullResync drops every derived cache this process holds, across every
// org, and rebuilds the global username set immediately rather than
// lazily -- used after a LISTEN reconnect, where a write made during the
// gap would otherwise never be noticed by anything.
func (br *notifyBridge) fullResync() {
	br.api.DropDerivedCaches()
	_ = br.users.resync(br.store) // best-effort: a failure leaves the set as it was; the next write or resync retries
	br.mu.Lock()
	br.searchWatermarks = map[string]time.Time{}
	br.groupWatermarks = map[string]time.Time{}
	br.mu.Unlock()
}

// checkWatermarks is the safety net for "NOTIFY silently never worked at
// all" (e.g. a transaction-mode connection pooler breaking LISTEN outright).
// For every currently-warm search/group cache entry it compares Postgres's
// own MAX(updated_at) against the newest value seen on a prior check, and
// only forces that one specific entry to rebuild on a mismatch -- never a
// blind global drop, which would make the next query after every tick pay a
// full rebuild over the whole collection at fleet scale.
//
// A newly-warm entry is first seen with no prior watermark to compare
// against, so this check establishes a baseline rather than rebuilding
// immediately; known, narrow limitation: a write landing in the brief
// window between that first sighting and the entry actually going warm,
// whose NOTIFY also independently failed, would not be detected by this
// path (it would still be picked up by a later legitimate write, an org
// delete, or a reconnect-triggered full resync). This is a best-effort
// safety net layered on top of NOTIFY, not the primary correctness
// mechanism.
func (br *notifyBridge) checkWatermarks(ctx context.Context) {
	for _, k := range br.api.WarmSearchKeys() {
		max, found, err := br.backend.MaxUpdatedAt(ctx, k.Org, k.Collection)
		if err != nil || !found {
			continue
		}
		key := k.Org + "\x00" + k.Collection
		br.mu.Lock()
		prev, seen := br.searchWatermarks[key]
		br.searchWatermarks[key] = max
		br.mu.Unlock()
		if seen && max.After(prev) {
			br.api.DropSearchIndex(k.Org, k.Collection)
			br.mu.Lock()
			delete(br.searchWatermarks, key) // re-baseline cleanly once it rebuilds
			br.mu.Unlock()
		}
	}
	// "groups" document writes are the security-sensitive half (a
	// revocation): group_members row writes are already kept current by the
	// ordinary observe path when NOTIFY is healthy, same as a local write,
	// so this check is scoped to the collection ReplayRemoteEvent's
	// groupsGen bump exists to protect.
	for _, org := range br.api.WarmGroupOrgs() {
		max, found, err := br.backend.MaxUpdatedAt(ctx, org, "groups")
		if err != nil || !found {
			continue
		}
		br.mu.Lock()
		prev, seen := br.groupWatermarks[org]
		br.groupWatermarks[org] = max
		br.mu.Unlock()
		if seen && max.After(prev) {
			br.api.DropGroupIndex(org)
			br.mu.Lock()
			delete(br.groupWatermarks, org)
			br.mu.Unlock()
		}
	}
}

// registerMetrics exposes the Listener's connection health on reg, so a
// sustained disconnect -- which means cross-pod cache propagation has
// degraded to the watermark safety net alone -- is a visible, alertable
// condition rather than something that silently self-heals at a hidden
// cost.
func (br *notifyBridge) registerMetrics(reg *metrics.Registry) {
	reg.Gauge("postgres_listener_connected",
		"1 if the postgres NOTIFY listener is currently connected, 0 otherwise",
		func() float64 {
			if ok, _ := br.listener.Connected(); ok {
				return 1
			}
			return 0
		})
	reg.Gauge("postgres_listener_connected_seconds",
		"seconds since the postgres NOTIFY listener last established its LISTEN connection, or 0 if it never has",
		func() float64 {
			ok, since := br.listener.Connected()
			if !ok || since.IsZero() {
				return 0
			}
			return time.Since(since).Seconds()
		})
}
