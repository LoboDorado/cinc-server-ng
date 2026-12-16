package api

import "github.com/cinc-project/cinc-server-ng/internal/store"

// Cross-pod replay surface.
//
// store.Watch only fires for writes made through this process's own *Store
// handle: a Backend shared by several processes (postgres) gives each one
// correct local events, but zero visibility into writes committed by peers.
// The server package's postgres NOTIFY bridge re-fetches a peer's write and
// hands it to ReplayRemoteEvent, which applies it through the exact same
// observers a local write already goes through -- so the search and
// group-membership index logic itself needs no cross-pod-specific branching,
// just this second event source.
//
// The Warm*/Drop* methods below exist for that same bridge's watermark-based
// safety net and reconnect handling: it needs to know which (org,
// collection)/org entries are actually cached (nothing to protect in a cold
// one) and a way to force a specific one, or everything, to rebuild.

// ReplayRemoteEvent applies a write event committed by a peer process
// sharing this API's store through a durable, multi-pod-capable backend to
// the derived indexes this process keeps locally. Like any store.Watch
// observer it must be cheap and must not write back into the store; unlike
// one, it may run on a goroutine other than the write's own, which is safe
// here because every observer it calls already takes its own lock rather
// than assuming a single caller.
func (a *API) ReplayRemoteEvent(ev store.Event) {
	if ev.Collection == "groups" {
		// groupIndexCache.observe only reacts to group_members writes (see
		// groupindex.go); a plain "groups" document write is otherwise only
		// ever noticed locally through groupsGen, a per-process counter a
		// peer's write would never advance. Bumping it here closes that gap
		// the same way Org.note already does for a local write -- without
		// it, a group revocation made on one pod would never invalidate
		// another pod's cached membership: a live authorization fail-open,
		// not just a stale search result.
		a.store.BumpGroupsGeneration()
	}
	a.searchIdx.observe(ev)
	a.groups.observe(ev)
}

// WarmKey names one (org, collection) pair the search index currently holds
// a cache for.
type WarmKey struct{ Org, Collection string }

// WarmSearchKeys returns every (org, collection) pair currently cached. A
// collection nobody has searched yet has no cache and nothing to protect.
func (a *API) WarmSearchKeys() []WarmKey {
	a.searchIdx.mu.RLock()
	defer a.searchIdx.mu.RUnlock()
	out := make([]WarmKey, 0, len(a.searchIdx.m))
	for key := range a.searchIdx.m {
		if org, coll, ok := splitIndexKey(key); ok {
			out = append(out, WarmKey{Org: org, Collection: coll})
		}
	}
	return out
}

// DropSearchIndex discards the cached search index for one (org, collection)
// pair, forcing the next query to rebuild it from the store.
func (a *API) DropSearchIndex(org, coll string) {
	a.searchIdx.mu.Lock()
	defer a.searchIdx.mu.Unlock()
	delete(a.searchIdx.m, indexKey(org, coll))
}

// WarmGroupOrgs returns every org currently holding a cached group-
// membership index.
func (a *API) WarmGroupOrgs() []string {
	a.groups.mu.RLock()
	defer a.groups.mu.RUnlock()
	out := make([]string, 0, len(a.groups.m))
	for org := range a.groups.m {
		out = append(out, org)
	}
	return out
}

// DropGroupIndex discards the cached group-membership index for one org,
// forcing the next authorization check to rebuild it from the store.
func (a *API) DropGroupIndex(org string) {
	a.groups.mu.Lock()
	defer a.groups.mu.Unlock()
	delete(a.groups.m, org)
}

// DropDerivedCaches discards every cached search and group-membership index
// this process holds, across every org.
func (a *API) DropDerivedCaches() {
	a.searchIdx.dropAll()
	a.groups.dropAll()
}
