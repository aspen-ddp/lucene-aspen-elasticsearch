# Indexing and search separated per index (`Todo.txt` item 1)

**Status:** approved 2026-12-25 and implemented the same day (commits c124cab to 16b0eb5 here, with the script and
documentation after them; fork commit 14d820958644).

## Intent

An Aspen primary is a `DEFAULT` copy: it indexes and searches, so ingest and search share its node, heap and block
cache. This item lets an index opt into a primary that only indexes (`ShardRouting.Role.INDEX_ONLY`) and replicas that
only search (`SEARCH_ONLY`, as today), and lets an operator say which nodes host which. Ingest and search nodes are then
sized separately, and a heavy query never slows indexing. Such an index is called *separated* below.

## Goals, non-goals, anti-goals

- Goal: no search, warming or search-side cache (global ordinals, nested filters) runs on a separated index's primary.
- Goal: primaries of separated indices go only to nodes that take indexing copies, and their replicas only to nodes
  that take search copies.
- Goal: losing a search node never stops ingest, and losing one of several replicas never stops search.
- Goal: realtime get, multi-get, term vectors, `_update`, `refresh=true` and `refresh=wait_for` work as on any Aspen
  index with replicas.
- Non-goal: **search surviving the loss of an ingest node.** Elasticsearch unassigns a lost primary's search replicas
  with it, so searches on that shard fail for the seconds of the failover, as today. `Backlog.txt` item 1 holds the
  change. Documented as a limit.
- Non-goal: separating an existing index in place. It is converted by a snapshot and a restore that changes the setting.
- Non-goal: idling a separated primary while nobody searches (`Todo.txt` item 4).
- Non-goal: per-index choice of nodes. All separated indices share one split of the nodes; tiers and allocation filters
  still apply on top.
- Anti-goal: any change for an index that is not separated, Aspen or not.
- Anti-goal: a search quietly falling back to the primary.

## Constraints

- `CLAUDE.md`'s rules: no reflection, no copied server code, nothing copied from `x-pack/`; a fork change is general,
  tested in Elasticsearch's own suites and leaves other indices unchanged. Crash-only.
- Nothing is needed from lucene-aspen.

## Approaches

How nodes are designated:

1. **A node setting (chosen by the user).** Set once per node, covers every separated index, combines with data tiers.
2. Per-index allocation filters for each side: more flexible, but every template must carry them.
3. Elasticsearch's `index` and `search` node roles: server code treats them as meaning stateless mode.

How the primary stops searching:

1. **A true `INDEX_ONLY` primary (chosen by the user).** Elasticsearch's search and get routing already skips
   unsearchable copies. With no started replica, searches fail while writes continue; the choice is fixed at creation.
2. A `DEFAULT` primary that search routing avoids while a replica is up: searches survive losing every replica, but
   they then land on an ingest node, and it needs a new hook in search routing.
3. A stateless-style engine committing at each refresh: dropped, as it would undo the pushed refreshes.

How writes continue with no active search copy (Elasticsearch's default `wait_for_active_shards` of 1 counts only
searchable copies where a shard has any):

1. **Default `index.write.wait_for_active_shards` to 0 for separated indices (chosen by the user).** Plugin only.
2. An opt-in fork change letting an active `INDEX_ONLY` primary satisfy 1: creation would still wait for the primary,
   but it is a second fork change, to a rule stateless mode shares.
3. Elasticsearch's rule kept: ingest would stop whenever a shard has no active search replica.

## What the review of `INDEX_ONLY` outside stateless mode found

| Path | Outside stateless mode | Action |
|---|---|---|
| Search, count, validate, field caps, disk usage, explain, get, multi-get, term vectors, data stream stats | routed to searchable copies only | none |
| Realtime get and multi-get on a replica; `_update`; `refresh=true` | already go through the primary, as for today's replicas | none |
| `refresh=wait_for` (`PostWriteRefresh`) | for an unsearchable primary, waits for a **flush** through `Engine.addFlushListener`; `InternalEngine` completes that only at the next flush, so the write stalls | engine override |
| Elasticsearch's warmers (`IndexWarmer`) | run on every refresh; only stateless mode exempts indexing nodes | fork change |
| `wait_for_active_shards` (`ActiveShardCount.enoughShardsActive`) | a count of 1 or more needs that many active **searchable** copies, so with no active replica each write is retried until it times out | provider default of 0 |
| Placement | no decider reads the role; `DesiredBalanceComputer` uses it only to simulate `ClusterInfo` | plugin decider |
| `DesiredBalanceComputer`, `UndesiredAllocationsTracker` | look for the `index`/`search` node roles, so a moved shard's source is not found in the simulation and one diagnostic log line is skipped; already so for today's `SEARCH_ONLY` replicas | none, documented |
| Bulk (`BulkPrimaryExecutionContext`) | drops the parsed request once done, as no replica needs it: right here too | none |
| Primary relocation (`PeerRecoveryTargetService`) | goes to `StatelessPrimaryRelocationAction`, which the plugin handles | none |

`ShardRoutingRoleIT` already runs `INDEX_ONLY` primaries on stock `InternalEngine` outside stateless mode.

## Design

### Index setting

`index.aspen.primary_searchable`: boolean, default `true`, index scope, final. `false` makes the index separated.

- Refused, naming the settings: `false` without `index.aspen.enabled`; `false` with an explicit
  `index.number_of_replicas: 0`, at creation, on open- and closed-index updates, and on a restore. The restore is
  refused before anything is created, through the existing `RestoredIndexMetadataValidator`.
- When neither the request nor a template names a replica count, the setting provider gives a separated index 1 replica
  instead of 0.
- Likewise, when neither names `index.write.wait_for_active_shards`, the provider sets it to 0, so writes need only the
  primary, which they wait for anyway. Index creation then waits for the primaries, not for
  a replica (`wait_for_active_shards` on the create request still can), and a search sent at once may fail until a replica starts.
  An explicit value, in the setting or on a request, is honoured: 1 or more means no write without that many active
  search copies. Resetting the setting to null returns to Elasticsearch's 1. Both are documented.
- The setting provider makes the refusals at creation, not `AspenStoreSettings.check` (corrected in the final review):
  Elasticsearch validates component and legacy templates on a temporary index without the provider's values, giving it
  0 replicas if the template names none, so `check` cannot tell an unset count from an explicit 0.
- A restore may change it either way (it is not `UnmodifiableOnRestore`): the restored index's roles are made afresh.
  This is how an existing index is converted. A 0-replica index needs `index.number_of_replicas` raised in the same
  restore. Providers do not run on a restore, so one that separates an index should also set
  `index.write.wait_for_active_shards: 0`; without it, writes stop while no replica is active. Documented, not refused.
- An ILM `allocate` action with `number_of_replicas: 0` fails on a separated index. Documented.

### Shard roles

`AspenRoleStrategy` gives a separated index's copy 0 `INDEX_ONLY`. Its replicas, and every other index, are unchanged.

### Node setting and placement

`aspen.node.copies`: `all` (default), `index` or `search`; static, node scope; any other value fails startup.

- The master must know every node's value, so the plugin publishes it as the node attribute `aspen_copies` through
  `Plugin.additionalSettings`, only when it is not `all`; a missing attribute means `all`. `AspenPlugin` therefore takes
  the node's `Settings` in its constructor. A `node.attr.aspen_copies` set by hand fails startup, naming
  `aspen.node.copies`.
- `AspenCopiesDecider`, from `ClusterPlugin.createAllocationDeciders`, applies only to separated indices. In both
  `canAllocate` and `canRemain` it answers NO for a primary on a `search` node and for a replica on an `index` node, and
  YES otherwise. Its explanation names the node's setting, the kind of copy and the index setting.
- It is strict. With no eligible node a copy stays unassigned, and allocation explain says why. A copy on a node that
  restarts with another value moves off it, copy-free as every Aspen move.
- It decides from the index setting and `ShardRouting.primary`, never forcing or relaxing any other decider. Data tiers
  still apply: with `_tier_preference: data_hot`, both kinds of node need the `data_hot` role.
- Indices that are not separated ignore it, Aspen or not. Operators keep them off these nodes with tiers or filters.
- On a node without `aspen.client.config` it still applies, so it is not listed in the existing "ignored" warning
  (corrected after the final review: the first version listed it).

### The primary

The engine stays `AspenPrimaryEngine`: publishing, announcing, fencing, the translog and the hand-off are unchanged.

- **No warming.** `AspenDirectoryFactory` opens an unsearchable copy's directory with warming disabled (`PrewarmOptions`
  at zero), from its `ShardRouting`. The primary engine then registers no warming listener, and the search engine that
  replaces it during a hand-off does not warm its first reader while writes are blocked.
- **No mirror.** An unsearchable copy never mirrors, even on a hot node, as a custom data path never does today. Its
  reads are merges and id lookups, and a mirror would make every ingest node hold a full copy. Its leftover mirror, if
  any, is removed as on a warm node. Serve-first waits do not apply to it.
- **The block cache** still serves its merges and id lookups; only searches and warming are gone. Ingest nodes can set a
  small `aspen.cache.memory_size`.
- **`refresh=wait_for`.** `AspenPrimaryEngine` overrides `addFlushListener` to complete at once with the last commit's
  generation. Its only caller is `PostWriteRefresh`, after the write's location has been refreshed, and here a refresh
  publishes. Elasticsearch then sends the unpromotable refresh, and the replicas poll the newest point. They ignore the
  generation, since points are ordered by term and version. A publish that failed behaves as it does today.
- **Search-idle.** Unchanged: with an assigned search copy it never idles. While its replicas are all unassigned it may,
  and a returning replica makes it publish what it held back.

### Fork change: no search warmers on an unsearchable copy

`IndexWarmer.warm` returns without running its listeners when the shard's routing entry is not searchable. Without it,
fields with `eager_global_ordinals` and nested documents load search structures into an ingest node's heap at each
refresh. Stateless mode, which already skips both on indexing nodes, and every searchable copy behave as before. It is
tested in Elasticsearch's own suites and becomes a new section of `docs/ElasticsearchForkDesign.md`.

## Failures

- **A replica's node is lost:** it reopens on another node that takes search copies. With one replica, searches on the
  shard fail until then; with more, the others serve. Writes continue throughout.
- **No node takes search copies:** the index is yellow, takes writes, and its searches fail on every shard.
- **No node takes indexing copies:** the index is red, and its replicas are unassigned too.
- **The primary's node is lost:** as today (see non-goals); the new primary goes to another node that takes indexing
  copies.
- **One data node:** a separated index can never be searched there, as Elasticsearch keeps a shard's copies on
  different nodes.

"Writes continue" and "takes writes" above hold for the default `wait_for_active_shards` of 0.

## Tests

- Unit: the settings, defaults (1 replica, `wait_for_active_shards` 0, neither overriding a given value) and refusals;
  the role strategy; the decider's full table, both methods, with absent attributes and indices that are not separated;
  the attribute published and the hand-set one refused; the directory opened without warming or mirror on a hot node;
  `addFlushListener` completing without a flush.
- In-process cluster, with `index`, `search` and `all` nodes:
  - placement, and copies staying unassigned with the reason, then assigned once a suitable node joins;
  - searches served by replicas only, with the primary's search counters staying 0;
  - `wait_for` completing with flushes made impossible by a high threshold, with the document found;
  - `refresh=true`, realtime get, multi-get, term vectors and `_update`;
  - moving a primary while indexing, with no warm;
  - creating and writing with no search node present; an explicit `wait_for_active_shards: 1` refusing such a write;
  - losing the search node (writes continue, searches return) and losing the ingest node (no acknowledged write lost);
  - closing and reopening; a node restarted with another value;
  - restores converting both ways, and one to 0 replicas refused with nothing created;
  - an ordinary Aspen index and a plain index placed as before.
- `scripts/check-plugin-aspen.sh`: a separated index across an `index` and a `search` node, indexed with `wait_for` and
  searched, with entitlements enforced.

## Documentation

`docs/Design.md` (roles, settings, placement, warming, tiers, limits), `docs/ElasticsearchForkDesign.md`, and
`Todo.txt`, whose item 1 is removed. Its claim that `DesiredBalanceComputer` places `INDEX_ONLY` copies is wrong, and
Design.md states what does.

## Left to the builder

Class layout beyond the names above, message wording, the order of the work, and which existing suites the tests join.
