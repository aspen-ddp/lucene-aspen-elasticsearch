# Search-idle primaries without search copies (`Todo.txt` item 1)

**Status:** implemented. `docs/Design.md`, "Primary engine", is current.

## Intent

`AspenPrimaryEngine.allowSearchIdleOptimization` is always false, so a primary that is written but never searched still
refreshes every interval: each refresh writes small segments to Aspen, publishes one fenced transaction, and later
costs merges. An Aspen index has no replicas by default, and Elasticsearch's commonest workload (logs, data streams:
heavy writes, rare searches) is exactly this case, where nothing reads the published points. The opt-out exists only
for search replicas, which show nothing but what the primary publishes; without any, it buys nothing.

## Goals, non-goals

- Goal: a primary whose shard has no search copy behaves as Elasticsearch's own search-idle primary: scheduled
  refreshes are skipped once it is search-idle, and its next search, `wait_for` write or explicit refresh refreshes it
  (`IndexShard.scheduledRefresh` and `awaitShardSearchActive`, unchanged).
- Goal: a search copy added later makes the primary refresh on schedule again, so the replica shows the writes made
  while the primary was idle within about one refresh interval (today's replica lag bound).
- Non-goal: idling the whole replication group. That waits for item 3 (pushed refreshes), where a replica waking from
  search-idle asks the primary to refresh.
- Anti-goal: a replica that shows stale data for longer than one interval after it is assigned.

## Constraints

- No fork change, no reflection, no copied server code (`CLAUDE.md`).
- Crash-only: nothing that must be released on close.
- Indices that are not Aspen indices are untouched (the engine is only Aspen's).

## Approaches

1. **Read the applied cluster state (chosen).** The plugin hands the engine factory the node's `ClusterService`;
   `allowSearchIdleOptimization()` looks up the shard's routing table in `clusterService.state()` and returns true only
   if it holds no assigned (initializing, started or relocating) `SEARCH_ONLY` copy. Called once per refresh interval
   per shard, it costs a few map lookups; nothing to register or clean up, no fork change.
2. **Register the `IndexShard` through an `IndexEventListener`** and ask its replication group. Adds a per-shard
   registry with its own lifecycle, and `IndexShard.getReplicationGroup` asserts primary mode and updates pending
   replication actions as a side effect: not meant to be polled.
3. **A fork hook** (say a replication-group supplier on `EngineConfig`). Cleanest coupling, but a fork change for
   something the plugin can already read.

## Design

- `AspenPrimaryEngine` takes a function answering "does this shard have an assigned search copy?" (so its suite can
  stub it); `AspenEngineFactory` builds it from the `ClusterService` the plugin got in `createComponents`.
- The answer counts unpromotable copies of the shard (role `SEARCH_ONLY`, `isPromotableToPrimary` false) that are
  assigned; an unassigned replica reads nothing and does not count. Initializing copies count, so a replica being
  recovered already wakes the primary. The index is looked up in its project's routing table; a shard missing from the
  applied state (index being deleted or created) answers "has a search copy" (the safe side: refresh as today).
- `allowSearchIdleOptimization()` returns the negation. Everything else is Elasticsearch's: the `index.search.idle.after`
  setting, an explicit `refresh_interval` disabling the optimisation, an inactive shard refreshing anyway.
- The applied state may trail the shard's own replication group by one cluster-state application; at worst the primary
  idles one more interval. A primary whose replicas are removed idles again from its next scheduled refresh.
- The primary's other refresh paths are unchanged: a relocation hand-off and an engine reset still flush and publish;
  `refreshNeeded` still includes a publish waiting to be retried, though a search-idle skip now defers that retry to the
  next search or wake, as it defers the refresh itself.

## Tests

- `AspenPrimaryEngineSuite`: with the stub answering "no search copy", `allowSearchIdleOptimization` is true; with "a
  search copy", false (replaces the test asserting it is always false).
- In a `TestCluster` (`index.search.idle.after: 1s`): a one-shard index without replicas goes search-idle, documents
  indexed meanwhile are not shown by the engine across several intervals (scheduled refreshes skipped, nothing
  published), and the next search finds them.
- Same index, idle with unshown writes, then `number_of_replicas: 1`: the replica finds the documents without an
  explicit refresh, within a few intervals.
- `AspenReplicaSuite`'s "Review Focus 4" (a search-idle primary with a replica keeps refreshing) stays as is.

## Docs

`docs/Design.md`: the primary engine paragraph on search idleness and the "Known limits" entry; `Todo.txt`: item 1
removed. `docs/ElasticsearchForkDesign.md` is unaffected (no fork change).

## Left to the builder

How the factory reaches the `ClusterService` (constructor argument or supplier, given plugin initialisation order),
and the exact routing-table lookup for the project.
