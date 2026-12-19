# Stage 3, second part: copy-free search replicas

Date: 2026-12-18. Status: accepted (2026-12-18). Project-sized. Follows `2026-12-17-lucene-aspen-elasticsearch-design.md` (the master
spec: fork changes 2 and part of 4, the plugin's search engine, replica recovery) and `Todo.txt` item 3. Copy-free
primary relocation, the rest of stage 3, gets the third and last spec of the stage.

## Intent

An Aspen index can have replicas, and each one costs only an open. A replica reads the primary's Aspen index in place.
It receives no operations, no files and no translog, and adds search capacity. This is parity with
lucene-aspen-opensearch, whose read-only replicas do the same.

Today (stage 2) an Aspen index is refused replicas: `index.number_of_replicas` above 0 and `auto_expand_replicas` are
refused at creation and on settings updates, the directory factory refuses a replica routing, and `AspenMoveDecider`
refuses moving any started Aspen shard.

## Goals

- `index.number_of_replicas: N` works for an Aspen index, at creation and as a later update, up and down. Each replica
  is a `SEARCH_ONLY` copy (unpromotable, searchable). The primary stays a `DEFAULT` copy and keeps serving searches.
- A replica's recovery opens the Aspen index and copies nothing, through `StatelessUnpromotableRelocationAction`.
- A replica shows the primary's refreshes:
  - on its own scheduled refresh, by polling Aspen (the user's choice: option 1 of the brainstorm). A replica lags the
    primary by up to about one refresh interval plus the time to open the new point;
  - at once for an explicit refresh (`_refresh`, `refresh=true`), which Elasticsearch already sends to unpromotable
    copies as `indices:admin/refresh/unpromotable` after the primary's refresh, and for `refresh=wait_for` (fork
    change 4: today Elasticsearch notifies unpromotable copies after a `wait_for` write only when the primary is not
    searchable);
  - for a realtime get or multi-get, which Elasticsearch already routes from an unpromotable copy to the primary
    (`TransportGetFromTranslogAction`) and which then waits on the replica for the primary's refresh.
- Replicas move copy-free: a `SEARCH_ONLY` relocation is a recovery through the same action, so lifting the move
  refusal for replicas costs nothing more.
- A lost replica is reallocated on any node at once, through the `aspen` allocator, as a lost primary is.
- Every other index behaves exactly as today. Each fork change is opt-in and behaves as before when unused.

## Non-goals

- Copy-free primary relocation (the next spec). Moving a started Aspen *primary* stays refused by `AspenMoveDecider`.
- Search replicas kept serving while a lost primary is reallocated: accepted as a gap (`Backlog.txt` item 1). When a
  primary fails, Elasticsearch unassigns its unpromotable copies; they are reallocated and reopened once the new
  primary starts.
- Auto-expanded replicas: still refused (a master-spec non-goal).
- Handing off scroll and point-in-time contexts when a replica moves. A moved replica's open contexts end with its
  source copy, as on any relocation in stock Elasticsearch.
- Caches, warming and tiers (stages 4 and 5). The replica's reader manager warms new segments as lucene-aspen does by
  default; nothing more.
- Promotable replicas (a master-spec non-goal).

## Anti-goals

- A replica ever taking `write.lock`, setting a lock token, creating the Aspen index, or writing to the index or the
  translog: any of these would fence or corrupt the primary.
- Aspen being slow or unreachable failing a replica's engine. A failed poll keeps what the replica shows and is
  retried at the next refresh.
- A listener (an explicit refresh, a realtime get) left waiting for good. Every waiting listener completes: when the
  replica shows the point, or with a failure when the engine closes.

## Constraints

- The standing rules of `CLAUDE.md`: fork changes general and proposable upstream (spotless, javadoc, tests in
  Elasticsearch's own suites, its `AGENTS.md`), no x-pack code copied (the stateless `SearchEngine` and
  `TransportStatelessUnpromotableRelocationAction` are read as references only), no reflection, crash-only,
  lucene-aspen untouched (nothing new is expected from it).
- `Design.md` and `ElasticsearchForkDesign.md` updated in the same changes.

## Approaches

Decided in the brainstorm:

- **How a replica learns of the primary's scheduled refreshes.** (1) The replica polls Aspen on its own refresh
  interval, as in OpenSearch; no fork change. (2) A fork change making the primary's scheduled refresh send the
  unpromotable refresh when it produced a new point: replicas see it at once, at the cost of a fork change and a
  message per refresh per shard. **Chosen: 1.** Explicit refreshes already reach replicas at once.
- **How the primary publishes refreshes.** A subclass of `InternalEngine` using its protected `createWriter` (to hold
  the `IndexWriter`) and `createInternalReaderManager` (to publish on every internal refresh), versus a new fork hook.
  **Chosen: the subclass**: Elasticsearch already offers those hooks to subclasses, so a fork change would add
  nothing. The master spec's "`InternalEngine` unsubclassed where possible" is met: the subclass overrides only these.
- **The replica's engine.** An engine built directly on `Engine` over `AspenNrtReaderManager` (the OpenSearch
  `AspenReplicaEngine`'s shape, and the stateless `SearchEngine`'s), versus `ReadOnlyEngine`, which opens one fixed
  commit and never sees later points. **Chosen: on `Engine`.**
- **`refresh=wait_for` with a searchable primary** (from the builder check). (1) A fork change notifying unpromotable
  copies after a `wait_for` write whenever the shard has any; (2) accept that `wait_for` guarantees visibility on the
  primary only, replicas catching up within a poll. **Chosen by the user: 1**, so `wait_for` keeps its documented
  meaning (visible to search) on every copy.
- **Replica recovery.** Registering the handler for `StatelessUnpromotableRelocationAction`, the action Elasticsearch
  already sends for every unpromotable recovery, as the stateless plugin does. No other route exists without a fork
  change.

## Design

### Fork

1. **Per-index shard roles** (master spec change 2). `ShardRoutingRoleStrategy` gains overloads taking the index's
   `IndexMetadata`: `newEmptyRole(int, IndexMetadata)`, `newReplicaRole(IndexMetadata)`,
   `newRestoredRole(int, IndexMetadata)`, each a default method delegating to today's method. Every call site that
   creates a copy for a known index passes it: `IndexRoutingTable` (new, restored and recovered shards) and
   `RoutingTable.Builder` (replica count updates), and any other found by the builder (the overloads' javadoc says
   strategies must answer both forms the same for an index they do not single out). `ClusterModule` still accepts at
   most one plugin strategy. Tests in `ShardRoutingRoleStrategy`'s and the routing tables' own suites, and an
   internal-cluster test with a plugin strategy giving one index `SEARCH_ONLY` replicas and every other index
   `DEFAULT` copies.
2. **Realtime term vectors on unpromotable copies** (master spec change 4, part). `TransportTermVectorsAction` sends a
   realtime request on a search shard through the primary only when the node is stateless; the fork keys it on the
   copy's role (`isPromotableToPrimary() == false`), which is the same set in stateless mode and includes the plugin's
   replicas. A test in its suite.
3. **`Engine.getSegmentInfo` protected** (master spec change 4, part). Today package-private `final`; made
   `protected final`, so a plugin engine reports `_segments` through Elasticsearch's own code. No behaviour change.

4. **`refresh=wait_for` reaches unpromotable copies of a searchable primary.** `PostWriteRefresh`'s `WAIT_UNTIL`
   branch refreshes unpromotable copies only when the primary is not searchable (stateless's layout), through a flush
   listener. The fork adds the other case: when the primary is searchable and its replication group has unpromotable
   copies, once the refresh listener fires it sends them the unpromotable refresh, as the `IMMEDIATE` branch does,
   with the primary's current reader generation (the exact source, such as the last refresh's result, is the
   builder's, following `IMMEDIATE`). Only a plugin role strategy produces that combination (stock clusters have no
   unpromotable copies; stateless primaries are not searchable), so every other cluster behaves as before. Tests in
   `PostWriteRefreshTests` for both layouts.

Each is its own commit, published with `publishToMavenLocal localDistro`, and gets a section in
`ElasticsearchForkDesign.md`.

### Plugin

- **Role strategy.** `AspenPlugin` returns a `ShardRoutingRoleStrategy`: for an `index.aspen.enabled` index, `DEFAULT`
  for the primary and `SEARCH_ONLY` for every replica; `DEFAULT` for every other index, and from the overloads without
  metadata (today's behaviour). The plugin refuses to load alongside another plugin's strategy (Elasticsearch already
  fails on two).
- **Refusals lifted.** `number_of_replicas` above 0 is accepted for Aspen indices, at creation and on update.
  `auto_expand_replicas` stays refused. The settings provider keeps setting 0 replicas by default (*my call*: replicas
  stay optional, as the user wanted when asking why every Aspen index needed one, and a single-node cluster stays
  green); an explicit value wins.
- **Directory for a replica.** The factory opens a replica's directory as it opens a primary's (off the applier
  thread, abandoned if the shard closes first), with two differences: it never creates the Aspen index (a missing index
  fails the replica's recovery; the primary creates it first, since Elasticsearch allocates a replica only after its
  primary is active), and it never sets a lock token. The engine never obtains `write.lock`.
- **Publishing on the primary.** `AspenPrimaryEngine extends InternalEngine`: `createWriter` keeps the writer;
  `createInternalReaderManager` wraps the manager so that each internal refresh publishes the writer's point through
  `AspenNrtPublisher`, after translog recovery is done, as `AspenPrimaryEngine` does in the OpenSearch plugin (port its
  publish logic: a `WriterFenced` publish fails the engine and the refresh; lucene-aspen reports any failed publish of a
  writer whose fence moved on as `WriterFenced`, so a primary that only refreshes after a takeover fails too). Every
  point carries user data the replica needs: the primary term, the local checkpoint and maximum sequence number, the
  commit generation the primary's reader reports (`CheckpointUserData`, ported). Every external refresh goes through an
  internal one, so each refresh a caller sees has published before it returns.
- **Search engine.** `AspenSearchEngine extends Engine`, chosen by `AspenEngineFactory` when
  `EngineConfig.isPromotableToPrimary()` is false. Ported from the OpenSearch `AspenReplicaEngine`:
  - an `AspenNrtReaderManager` over the shard's directory; readers wrapped as `ReadOnlyEngine` wraps them; the
    config's internal and external refresh listeners wired (the external ones carry `wait_for`'s listeners; the spec
    first said internal only) (amended during implementation);
  - `refreshNeeded` always true, so the scheduled refresh polls; `maybeRefresh` does not block, `refresh` does;
    search-idle shards skip polling and refresh on their next search, as Elasticsearch does for any shard;
  - sequence-number stats and the local checkpoint from the shown point's user data; the global checkpoint as
    Elasticsearch's unpromotable recovery sets it, or the shown point's local checkpoint (data in Aspen is durable);
  - no translog: translog stats empty; every write, flush, merge and history operation refused as a read-only engine
    refuses it;
- `addPrimaryTermAndGenerationListener(term, generation, listener)`: completes from the first refresh that *began
    after the listener was added* and shows a point whose primary term is at least the requested one. The requested
    generation is not compared (*my call*, from the builder check): Elasticsearch's generation is a commit generation,
    which a published NRT point need not advance, and the reader's reported commit generation can lag the last commit
    (`InternalEngine` itself takes the greater of the two). Ordering makes the comparison unnecessary: every request
    that reaches a replica (an explicit refresh, `refresh=true` or `wait_for`, a realtime get) is sent only after the
    primary's refresh or flush has returned, and each internal refresh, a flush's included, publishes before it
    returns, so any refresh the replica begins afterwards shows that point or a newer one. A new listener starts a
    refresh at once (on the refresh pool, not the caller's thread) rather than waiting for the next scheduled one; a
    refresh already in flight cannot complete it with an older point. Listeners still waiting when the engine closes
    fail. The builder pins the ordering with tests: an explicit refresh, `refresh=true` and a realtime get on a
    replica each see a document indexed just before. A refresh that keeps its reader behind a newer point it cannot
    show yet (lucene-aspen's `lastRefreshKeptBehind`: a second gone file; later, mirror mode's point not yet local)
    does not count: it completes no listener, location listeners included, and is retried (amended with the deferred
    minors);
  - `getLastUnsafeSegmentGenerationForGets` is not needed on a replica (only the primary's is asked);
  - `segments()` through `Engine.getSegmentInfo` (fork change 3).
  A failed poll logs at warn and keeps what is shown: Aspen being unreachable never fails the engine. A corruption a
  replica finds is reported as itself: its directory refuses `Store.markStoreCorrupted`'s marker with Elasticsearch's
  `ImmutableDirectoryException`, which the store expects of a directory that cannot write (amended with the deferred
  minors).
- **Replica recovery.** A transport action registered for `StatelessUnpromotableRelocationAction.TYPE`. On the target
  node, for the request's shard (checked against its allocation id and the cluster-state version, as the request
  carries them): `preRecovery`, then `prepareForIndexRecovery` (amended during implementation), then
  `openEngineAndSkipTranslogRecovery` (the search engine
  opens the newest point; a failure fails the recovery and Elasticsearch retries allocation), then
  `notifyEngineOpenedForUnpromotableRecovery`, honouring `ensureRecoveryNotCancelled` between steps. It copies nothing,
  never reaches `RecoveryTarget`'s file-based bootstrap (which would create a translog and take `write.lock`; a test
  pins this), and never contacts the source node: a relocation and a first recovery are the same open.
- **Moves.** `AspenMoveDecider` lets `SEARCH_ONLY` copies rebalance and move; primaries stay refused until the next
  spec.
- **Allocation.** The `aspen` allocator already declines every shard, so replicas are placed by the balancer on any
  eligible node, never on the primary's node (Elasticsearch's same-shard decider).

### Tests

In-process cluster suites (`TestCluster`), as for stage 2, plus the fork's own:

- an Aspen index with 2 replicas on 3 nodes goes green; each replica's recovery copied 0 bytes and the replicas'
  directories never obtained `write.lock` or set a token;
- a document written with `refresh=wait_for` is found at once by a search on each replica;
- documents indexed then refreshed explicitly are found by searches routed to each replica (`preference=_shards`/
  `_only_nodes`); without an explicit refresh they appear within a few refresh intervals;
- realtime get, multi-get and term vectors from a replica see an unrefreshed document;
- replicas added to and removed from an existing index; a replica moved by reroute and by an exclusion filter; a
  replica's node lost and the replica reallocated; the primary's node lost: the new primary takes over at a higher
  term, replicas are reallocated, searches work again and nothing indexed before is lost;
- Aspen unreachable for a replica: its engine stays open and shows the last point; it catches up when Aspen returns;
- a replica opened before its primary has ever published shows the newest commit;
- a plain index on the same cluster keeps `DEFAULT` replicas recovered by file copy;
- `auto_expand_replicas` still refused; a started primary still refused a move;
- `scripts/check-plugin-aspen.sh` extended: an index with one replica on its two nodes, searched on each copy.

### Docs

`Design.md` (replicas implemented; the interim refusals narrowed; the primary engine's publishing; the search engine;
recovery), `ElasticsearchForkDesign.md` (fork changes 1–4), `Todo.txt` (item 3 split: replicas done, relocation left;
the stage 1 check on `createEmptyTranslog` answered for replicas), `README.md` if it says replicas are refused.

## Left to the builder

- The exact Elasticsearch call sites for the role overloads, and the test classes they go in.
- The exact user-data keys of a published point, and how the search engine reports sequence-number stats and the
  global checkpoint, following `ReadOnlyEngine` and the OpenSearch `AspenReplicaEngine`.
- Which `Engine` methods the search engine implements and which refuse, following the OpenSearch port.
- Thread pools for the listener-driven refresh and for the recovery action's steps (never the transport thread for
  Aspen I/O).
- Task boundaries: the fork changes first (they are what the plugin builds against), then publishing, the search
  engine, recovery, refusals and moves, tests and docs.
