# lucene-aspen-elasticsearch Design

This document describes lucene-aspen-elasticsearch: an Elasticsearch plugin that stores each shard's Lucene index and
translog in Aspen through lucene-aspen. It is kept up to date with the code (see `CLAUDE.md`); parts designed but not
yet built are marked **planned**. The dated specs in `docs/superpowers/specs/` record how each part was decided; where
they and this document differ, this document and the code are current. The changes it needs on the Elasticsearch fork
are explained for reviewers in [ElasticsearchForkDesign.md](ElasticsearchForkDesign.md).

**Status:** all five stages are implemented, and since then a primary without search replicas goes search-idle
(`docs/superpowers/specs/2026-12-20-search-idle-primaries-design.md`, see "Primary engine"), Aspen indices refresh
every 5 s by default (`docs/superpowers/specs/2026-12-20-refresh-default-design.md`, fork change 15), and a primary
pushes each point it publishes to its search replicas, which poll Aspen on that rather than at every scheduled refresh
(`docs/superpowers/specs/2026-12-21-pushed-refreshes-design.md`, see "Pushed refreshes"; no fork change). A primary with
search replicas goes search-idle too, once every one of them agrees to be held back
(`docs/superpowers/specs/2026-12-25-group-wide-search-idling-design.md`, see "Group-wide search idling"; no fork
change). An index may also separate indexing from search, on different nodes
(`docs/superpowers/specs/2026-12-25-separated-indexing-and-search-design.md`, fork change 16, see "Separated indexing
and search"), and be shrunk (`docs/superpowers/specs/2026-12-25-shrink-design.md`, see "Shrink"; no fork
change). Stage 5
(`docs/superpowers/specs/2026-12-20-hot-and-warm-tiers-design.md`, see "Hot and warm tiers"): hot nodes mirror their
shards locally, serving first, with the mirror counted in disk accounting; it needed no fork change, and one general
option from lucene-aspen (`MirrorOptions.usableSpace`, below). Stage 4
(`docs/superpowers/specs/2026-12-20-caches-and-warming-design.md`, see "Caches and warming"): node settings for the
block cache and its disk tier, and primaries warming new segments as replicas do, with no fork change. Stage 3's
copy-free search replicas (`docs/superpowers/specs/2026-12-18-search-replicas-design.md`: fork changes 10 to 13 of the
fork guide, the search engine, replica recovery, moves and failures) and its copy-free primary relocation
(`docs/superpowers/specs/2026-12-19-primary-relocation-design.md`: fork change 14, the relocation handler and the
lifting of the move refusal) are implemented, and checked against a real Aspen system by
`scripts/check-plugin-aspen.sh`. Two fork changes the master spec planned for stage 3 are not built: search replicas
kept serving while a lost primary is reallocated (dropped: those searches fail for the seconds of the failover, as
documented under "Failures with replicas"; `Backlog.txt` item 1 holds the possible change), and a non-blocking engine
reset (not needed: a hand-off aborted after the swap fails the shard instead of reopening a writer). Stage 0
(`docs/superpowers/plans/2026-12-17-skeleton.md`): the build, a plugin zip that installs and loads in the fork's
distribution with entitlements enforced, and an in-process test cluster. Stage 1
(`docs/superpowers/specs/2026-12-18-translog-design.md`): the fork's translog provider, the translog over an `AspenLog`,
and the engine factory, tested at the engine level. Stage 2 (`docs/superpowers/specs/2026-12-18-store-design.md`): the
`aspen` store, its settings and interim refusals, the allocator, deletion, snapshots and restores, tested in process and
against a real Aspen system. After the stages, a cluster can keep its state in Aspen and come back after losing every
node (`docs/superpowers/specs/2026-12-26-cluster-state-in-aspen-design.md`, fork changes 17 to 24, see "Cluster state in
Aspen"). Nothing more is scheduled; known gaps are in `Todo.txt` and ideas for later in `Backlog.txt`.

## What it is

lucene-aspen is a library: an `AspenDirectory` that stores a Lucene index in Aspen, a distributed transactional object
store, with one fenced writer per index on any host, readers on any hosts that see each commit or each refresh of the
writer, and `AspenLog`, a durable, fenced operation log per index. It knows nothing of Elasticsearch. This project is
where Elasticsearch meets it, as `../lucene-aspen-opensearch` is where OpenSearch does; that project is the reference
for behaviour and tests.

A shard of an Aspen index exists once, in Aspen. Every copy of it (the primary, its search replicas, a relocation
target) opens that one index in place; a node's local disk holds at most a cache. Acknowledged writes survive the loss
of every Elasticsearch node. Recovering, relocating or adding a copy opens the shard rather than copying it.

## Approach

Three ways were considered (the spec has the comparison):

- **Plugin only**, on stock Elasticsearch, as Elastic's stateless mode is built: every index must be in Aspen (shard
  roles are cluster-wide), primaries cannot search, every index needs a replica, and the translog keeps local scratch
  files with every operation written twice.
- **Plugin plus a small fork (chosen).** The fork generalises hooks Elasticsearch already maintains for its stateless
  mode, so one index can opt in, its primary can search, and the translog lives only in Aspen.
- **Full parity with the OpenSearch fork** (promotable read-only replicas): as large as that whole fork, against the
  grain of Elasticsearch, for little gain once writer takeovers are ordered by primary term.

How Elasticsearch's model maps onto the OpenSearch plugin's:

| Need | lucene-aspen-opensearch (on its fork) | Here |
|---|---|---|
| replicas receive no writes | the `SHARED_STORE` replication type | shard roles: a `DEFAULT` (searchable) primary (`INDEX_ONLY` in a separated index) and `SEARCH_ONLY` replicas, which Elasticsearch already leaves out of the write path, checkpoints and leases (fork: roles chosen per index) |
| replicas see refreshes | polling at the refresh interval | pushed: after each publish the primary announces the point to its search replicas (`internal:aspen/published`, the plugin's own action), which poll Aspen on it; a fallback poll (`index.aspen.replica_fallback_poll_interval`, 30 s) covers a lost announcement; an explicit refresh, `refresh=true` and `refresh=wait_for` still notify search replicas at once (`indices:admin/refresh/unpromotable`); the replica's engine opens the newest published point; while nobody searches the shard its primary stops refreshing on schedule, and the next search on a replica wakes it (`internal:aspen/hold_back`, `internal:aspen/wake`) |
| realtime get | routed to the primary | already routed to the primary for search replicas; realtime term vectors first refresh through the primary (`EnsureDocsSearchableAction`, a plugin handler) |
| copy-free replica recovery | a shared-store recovery source | a handler for `StatelessUnpromotableRelocationAction` |
| copy-free primary relocation | `IndexShard.relocated` changes | `TransportAspenPrimaryRelocationAction`, a handler for `StatelessPrimaryRelocationAction` (fork: for a searchable primary too) |
| lost primary on any node | `index.shared_store.allocate_lost_primary` | an `ExistingShardsAllocator` named `aspen`, chosen per index |
| local size for disk accounting | `StoreStats` local size | `ByteSizeDirectory` (local size and data-set size); no fork change |
| a node's tier | `aspen.node.tier`, default warm | `aspen.node.tier`, defaulting from the node's data-tier roles; an index moves between tiers by `_tier_preference` (ILM's `migrate`), as an ordinary copy-free relocation |
| serve-first off: new hot copies wait for their download | an `IndexEventListener` | a wait in the plugin's two recovery actions (`AspenServeFirstWait`) |
| translog without local files | the `TranslogProvider` | the same, added to this fork |
| writer failover in seconds | takeovers ordered by primary term | the same: Elasticsearch raises the primary term whenever a primary is initialized |

## Elasticsearch fork

Branch `lucene-on-aspen` of `../elasticsearch` (upstream main, 9.7.0-SNAPSHOT). Each change is opt-in, keeps
behaviour unchanged for other indices, and is written to be proposed upstream; [ElasticsearchForkDesign.md](ElasticsearchForkDesign.md)
explains each in full.

- **`MockNode` without `ESTestCase` (implemented).** The test framework's `MockNode` no longer loads `ESTestCase` when
  its settings give a transport port, so this project's tests, which run outside Elasticsearch's randomized runner,
  can start nodes.
- **Translog provider (implemented, stage 1).** An `EngineTranslog` interface extracted from what `InternalEngine`
  needs of `Translog`, a `TranslogProvider` from `EnginePlugin.getTranslogProvider(IndexSettings)` carried on
  `EngineConfig`, and every shard-level local translog call routed through it; indices without a plugin provider get
  `LocalTranslogProvider`, which runs the code those call sites ran before.
- **In-sync check for shared-store allocators (implemented, stage 2).** `IndexMetadataUpdater` accepts an
  existing-store primary with a fresh allocation id for any non-gateway existing-shards allocator, not only
  `stateless`'s, so the `aspen` allocator's lost and restarted primaries pass its assertion.
- **Index settings a restore keeps (implemented, stage 2).** `Setting.Property.UnmodifiableOnRestore`: a restore
  refuses to change or remove such a setting, as it does the core list. `index.aspen.enabled` has it, so a restore
  cannot turn an index's Aspen store on or off.
- **The size alone for shard placement (implemented, stage 3).** `Store.estimateSizeInBytes`: `IndexService` places a
  new shard by the average size of the index's shards on the node, on the cluster applier thread, and now reads only
  their sizes there, not their data-set sizes, which for an Aspen shard means listing its files in Aspen.
- **Restored index metadata validators (implemented, stage 3).** `ClusterPlugin.getRestoredIndexMetadataValidators`:
  a plugin checks each index a restore is about to create or replace, against its snapshot, after `index_settings` and
  `ignore_index_settings` apply and before the cluster state changes; a refusal fails the whole restore. The plugin
  refuses an Aspen index restored with another store type or allocator.
- **Per-index shard roles (implemented, stage 3).** `ShardRoutingRoleStrategy` gains `newEmptyRole(int,
  IndexMetadata)`, `newReplicaRole(IndexMetadata)` and `newRestoredRole(int, IndexMetadata)`, defaulting to the
  methods without the index, and every copy created for a known index (new, recovered, restored, replicas added by a
  replica count change) asks those, so one strategy can give an Aspen index `SEARCH_ONLY` replicas and every other
  index `DEFAULT` copies.
- **Copy-free relocation for a searchable primary (implemented, stage 3).** A directory factory may declare
  `sharesStoreAcrossCopies()`; a primary relocation on such a store goes to `StatelessPrimaryRelocationAction` though
  the primary is searchable. `AspenDirectoryFactory` declares it, and the plugin registers
  `TransportAspenPrimaryRelocationAction` for the action (see "Primary relocation" under the plugin).
- **Realtime term vectors keyed on shard role (implemented, stage 3).** A realtime term-vectors request on a copy that
  is not promotable to primary goes through the primary first, as in stateless mode, instead of reading locally.
  Realtime multi term vectors does the same. Outside stateless mode the plugin must register a handler for
  `EnsureDocsSearchableAction`: it registers `TransportAspenEnsureDocsSearchableAction`.
- **Segment reporting for engine subclasses (implemented, stage 3).** `Engine.getSegmentInfo` is `protected final`.
- **wait_for refresh reaching search copies (implemented, stage 3).** `refresh=wait_for` on a searchable primary with
  unpromotable (search-only) copies now sends them the refresh request after the primary's refresh.
- **Search replicas kept serving while a lost primary is reallocated (dropped, stage 3).** Not built: the outage is
  documented, and `Backlog.txt` item 1 holds the possible change.
- **A 5 s refresh default for shared-store allocators (implemented).** `index.refresh_interval` defaults to 5 s, as
  stateless's does, for any index whose existing-shards allocator is not the gateway allocator, so for every Aspen
  index (allocator `aspen`): each refresh writes segments and a publish to Aspen. A default, not a setting written into
  the index, so search-idle still applies (`IndexSettings.isExplicitRefresh` stays false). The stateless minimum of 5 s
  is not extended: an Aspen index may still set 1 s.
- **No search warmers on an unsearchable copy (implemented).** `IndexWarmer`, which loads global ordinals and bitset
  filters for the next search at each refresh, does nothing on an `INDEX_ONLY` copy. Elasticsearch leaves that work out
  on indexing nodes only in stateless mode; a separated index's primary needs it left out too.
- **An election strategy named by a plugin (implemented).** `ClusterCoordinationPlugin.getElectionStrategyName()` wins
  over `cluster.election.strategy`, which the voting-only node plugin already sets and two plugins may not both set.
  This and the next seven are for cluster state in Aspen (see "Cluster state in Aspen").
- **How a failed cluster state commit surfaces (implemented).** `PersistedClusterStateService.onCommitFailure` lets a
  service throw an ordinary exception where the default `IOError` stops the node.
- **Cluster state writes open to plugins (implemented).** `Writer.writeIncrementalStateAndCommit` and
  `writeLegacyNodeMetadata` are public.
- **Node metadata from a commit's user data (implemented).** `PersistedClusterStateService.nodeMetadata(Map)` tells which
  version wrote a cluster state commit in any `Directory`, so a node can refuse one from a newer version.
- **The metadata upgrade for a plugin's persisted state (implemented).** `ClusterCoordinationPlugin` has a
  `getPersistedStateFactory` overload that receives the upgrade Elasticsearch runs on metadata it loads itself, for the
  plugin to apply to every state it loads.
- **Which nodes a candidate asks to join (implemented).** `ElectionStrategy.shouldSendStartJoinRequest` chooses, among
  the discovered nodes, those a candidate or an abdicating master asks to join; the candidate is always asked. A node
  elected by its own vote alone can so leave out nodes of another cluster, whose master the request would depose.
- **Provider settings kept on failure indices (implemented).** `IndexSettingProvider.keepsSettingsOnFailureIndices`: a
  provider may declare that its settings stay on a data stream's failure index, where Elasticsearch otherwise drops all
  but a fixed list. The plugin's providers declare it when the cluster state is in Aspen, to keep every index there (see
  "Every index in Aspen").
- **A failed load of the state after a later election (implemented).** A new master whose load of the stored state
  fails stands down only if it is still in the term the load was for. A candidate can win a second term while it loads
  the state for the first, and that first load then fails, as it must.
- **Non-blocking engine reset (not needed, stage 3).** A hand-off aborted after the swap fails the shard instead of
  reopening a writer, so no engine reset is involved.

## The plugin

`AspenPlugin` (package `io.github.aspen_ddp.lucene.elasticsearch`) is the plugin class. Its parts:

- **Opting in (implemented, stage 2).** `index.aspen.enabled`; an `IndexSettingProvider` sets the store type, the
  `aspen` allocator, a zero node-left delay and, unless the request or a template names a count, no replicas for those
  indices: see [The store](#the-store-implemented-stage-2).
- **Store (implemented, stage 2).** The `aspen` store type: one Aspen client per node, an `AspenDirectory` per shard,
  restarts that reopen the shard's Aspen index, index deletion, snapshots and restores.
- **Translog (implemented, stage 1).** A translog over an `AspenLog`, through the fork's translog provider, with no
  local files: see [The translog](#the-translog-implemented-stage-1).
- **Primary engine (implemented, stage 1; publishing implemented, stage 3).** `AspenEngineFactory` opens an
  `AspenPrimaryEngine` once older writers are fenced by the primary term. It is Elasticsearch's own `InternalEngine`
  through its protected hooks: `createWriter` keeps the `IndexWriter`, and `createInternalReaderManager` adds a refresh
  listener to the internal reader manager that publishes the writer's point to Aspen (lucene-aspen's
  `AspenNrtPublisher`, which opens its own NRT reader on the writer) at each internal refresh. Every external refresh
  runs an internal one first, and a flush refreshes internally, so each refresh a caller sees has published before it
  returns. Nothing is published while translog recovery is pending: until then the writer holds only the last commit and
  part of the translog, behind the point the previous writer published, which replicas would otherwise show (points are
  ordered by writer epoch); the publisher is built, publishing, at the first internal refresh after it. Each point's
  user data (`CheckpointUserData`, keys as in lucene-aspen-opensearch) carries the processed local checkpoint captured
  before the refresh (also given as the max sequence number) and the primary term; every commit carries the primary term
  too (`getCommitExtraUserData`), so whichever of the two a replica shows has its term. A `WriterFenced` publish
  (another writer took `write.lock`, or its lease is lost) fails the engine and the refresh: lucene-aspen throws
  `WriterFenced` for any failed publish once the writer's fence has moved on or its lease is lost (so a quiet primary
  that outlives its lease expiry through an Aspen outage fails its engine at its next refresh, as Lucene's
  `LockValidatingDirectoryWrapper` would fail a writer whose lock is no longer valid), so an old primary that only
  refreshes after a takeover, whose retried publish fails on a file the new writer deleted, fails its engine too, rather
  than warning at each refresh; any other publish failure is logged and the next refresh publishes again,
  `refreshNeeded` staying true until it has, so a quiet primary's scheduled refresh still runs and retries; failures
  once the engine is closing are logged at debug. Close, `flushAndClose` and `failEngine` close the publisher, but
  nothing depends on it: its holds are in the writer and vanish with it. Whether the primary may go search-idle
  depends on its search replicas: its own idleness counts only searches on the primary, while they show only what it
  publishes. So `allowSearchIdleOptimization`, which `IndexShard.scheduledRefresh` asks when there is something to
  refresh, answers from the shard's assigned search copies, which `AspenSearchCopies` reads from the node's applied
  cluster state (assigned unpromotable copies, initializing ones included, a relocating one as both its source and its
  target). Without one (an Aspen index's default, and the usual case for logs and data streams), nothing reads its
  published points but its own searches, and Elasticsearch's search-idle applies unchanged (spec
  `2026-12-20-search-idle-primaries-design.md`). With some, it answers true only once each has consented to being held
  back, and until then asks those that have not (see "Group-wide search idling"); in an index with an explicit
  `index.refresh_interval` it answers false and asks nobody. A shard missing from the state answers false too, its
  copies being unknown. While the primary idles, scheduled refreshes are skipped, so nothing is written or published for
  them, and its next search, a `wait_for` write, an explicit refresh or a replica's wake refreshes it; a publish waiting
  to be retried waits too, until a `wait_for` write, an explicit refresh or a replica's wake, or the first scheduled
  refresh after the primary's next search (a search with nothing new to show refreshes nothing, but ends the idleness).
  A replica being added has not consented, so the primary's next scheduled refresh runs and publishes what it held back.
  The applied state may trail the shard's replication group by one application, so the primary may idle one interval
  more. For a primary relocation's hand-off, `prepareForHandoff` flushes and refreshes, and refuses
  (`IllegalStateException`) while a publish waits to be retried or nothing is published yet, so the source never swaps
  its engine with a refresh its replicas and the target cannot see; run before the swap, its refusal aborts the hand-off
  and the primary keeps its writer. `prepareForEngineReset` repeats the check as a backstop when
  `IndexShard.resetEngine` swaps the engine, where Elasticsearch fails the shard on any refusal. Each refresh of
  searches' readers also warms the segments it adds, after
  publishing (stage 4: see "Caches and warming"). Each publish that succeeds and publishes a point is announced to the
  shard's search replicas while it has a search copy (`AspenSearchCopies`, as for search-idle; a shard missing from the
  state counts as having one), so a primary without one sends nothing (see "Pushed refreshes").
  `AspenNrtPublisher.publish()` returns nothing and publishes only when the writer's reader changed, so the engine
  learns of a point from its user-data callback, which runs once per point inside the publish and records the point's
  primary term and `SegmentInfos.getVersion()`; the engine announces after the publish returns (its record committed),
  only if the callback ran during that call. Both publishing calls announce: the publisher's construction (the first
  point, after translog recovery) and `publish()`. A refresh with nothing new announces nothing; a failed publish
  announces nothing, and its retry, which re-publishes, announces once it succeeds; a fenced one announces nothing. The
  announcement never waits on the network: each engine has an `AspenAnnouncer` (built by `AspenEngineFactory`) that
  keeps at most one announcement in flight and, while one is, only the newest waiting one, sent when the one in flight
  ends; so a burst of `wait_for` refreshes costs two messages, not one per refresh, and announcements never queue behind
  a slow replica.
- **Engine plugin (implemented, stage 1).** `AspenPlugin` is an `EnginePlugin`: for an index whose `index.store.type`
  is `aspen` it supplies the engine factory and the translog provider, and for any other index nothing, so
  Elasticsearch's own apply.
- **Search engine (implemented, stage 3).** For a config not promotable to primary, `AspenEngineFactory` opens an
  `AspenSearchEngine` without fencing anyone (no lock token, no `write.lock`). Ported from lucene-aspen-opensearch's
  `AspenReplicaEngine`, it reads the primary's index in place through an `AspenNrtReaderManager` on the shard's own
  directory, showing the newer of the newest published point and the newest commit, its readers wrapped as
  `ReadOnlyEngine` wraps them (soft deletes, `ElasticsearchDirectoryReader`), warmed with the config's warmer before
  they are shown, with the config's internal and external refresh listeners wired. The scheduled refresh polls Aspen
  only when there is something to show or the fallback is due (see "Pushed refreshes"): `refreshNeeded` is true while
  the engine is held (its primary may be holding writes back: see "Group-wide search idling"), while the newest
  announcement recorded (`announced`, keeping the highest term, then the highest version within it) is not
  shown yet, or once the last poll began at least `index.aspen.replica_fallback_poll_interval` ago; otherwise
  `IndexShard.scheduledRefresh` skips the engine and nothing reads Aspen. An announcement is shown once the shown point
  has a higher term, or the same term and a `DirectoryReader.getVersion()` at least the announced `SegmentInfos`
  version (the primary's and the replica's versions are the same number, which `AspenSearchEngineSuite` pins); a shown
  point with no term never shows one. The fallback clock starts as the engine opens (which reads the newest point) and
  restarts at every poll begun, whatever started it and failed ones included, so an Aspen outage is not polled
  harder. `refreshForAnnouncement` queues a blocking refresh on the refresh pool, sharing the listeners' guard (at
  most one queued and not yet begun per shard, which covers every announcement recorded before it begins); blocking,
  because a poll in flight may have read Aspen before the primary published, and a non-blocking refresh would be
  skipped behind it. A refresh that fails or keeps its reader behind leaves the announcement unshown, so
  `refreshNeeded` stays true and the next scheduled refresh retries. A handed-off primary's engine records no
  announcement: its point is frozen until it is removed. `refresh` always polls,
  blocking. `maybeRefresh`, which `IndexShard` calls once it has decided on a scheduled refresh or for a search of an
  idle shard, polls without blocking, skipped if a refresh is in flight; on a held engine it wakes the primary first.
  Sequence-number stats come from the shown point's user data (`CheckpointUserData`); the last synced global checkpoint
  is its local checkpoint (the data is durable in Aspen). A refresh polls Aspen first, then wraps (reading the soft
  deletes, through Aspen) and warms the reader it found, and tells the reader manager's listeners only of a poll that
  reached the newest point (lucene-aspen's `lastRefreshKeptBehind` false) and a reader made ready: one that fails, at
  either step, or keeps its reader behind a newer point it cannot show yet (a second gone file; later, mirror mode's
  point not yet local), runs no listener (the reader manager's own refresh, which Lucene would tell them of even when it
  fails, then cannot fail while the engine is open), so it completes no `wait_for` location listener or term listener,
  and is retried while term listeners added before it wait. There is no translog (empty stats); writes and
  `getForUpdate` are refused, and flushes and history operations answered as `ReadOnlyEngine` answers them. A force
  merge is a no-op, as in the stateless search engine and lucene-aspen-opensearch's `AspenReplicaEngine`: `_forcemerge`
  runs on every copy, the primary merges the index the replica reads, and the replica shows the merged segments at its
  next refresh. A get is answered from the shown point, as `ReadOnlyEngine` answers it: realtime term vectors and gets
  that end on a replica do so after the primary made the document searchable. `segments` goes through
  `Engine.getSegmentInfo` (fork change 3). A failed refresh (Aspen unreachable) is logged and keeps the shown reader; it
  never fails the engine. A shown point whose state cannot be read (malformed user data) keeps the previous state,
  logged, and the refresh's other listeners still run. `addPrimaryTermAndGenerationListener` completes, with the shown
  point's commit generation, from the first refresh begun after the listener was added that reached the newest point
  whose shown point (a commit's included) carries a primary term at least the one asked; the generation asked is not
  compared, ordering making it unnecessary (spec: "Search engine"). Adding a listener queues a refresh on the refresh
  pool unless one is queued and not yet begun (it begins after the listener was added, so it covers it): at most one per
  shard waits there, however many realtime gets reach the replica. While listeners added before it wait, a refresh that
  failed, kept its reader behind, or shows a term older than one they wait for, is retried after a second (unless all
  have completed meanwhile), so a search-idle shard completes them too; those still waiting when the engine closes fail
  with `AlreadyClosedException`. `getTranslogLastWriteLocation` hands out a new, higher location at each call (the
  refresh listeners, as the reader manager's refresh begins, get the one taken when that refresh polled), so a location
  is covered only by a refresh that polled after it was handed out, while the engine was not held, and reached the
  newest point: a search-idle replica's next search waits for the poll it starts (with one fixed location, the last
  refresh before the shard went idle would already cover it). `getLastWriteNanos` answers the current time:
  `IndexShard.flushOnIdle`, its only reader, would otherwise mark a replica, which sees no writes, inactive minutes
  after its engine opened, and Elasticsearch skips no refresh of an inactive shard, searched or not. A replica has
  nothing to flush, so nothing is lost.
- **Shard roles (implemented, stage 3).** `AspenRoleStrategy`, the plugin's `ShardRoutingRoleStrategy`, through the
  fork's per-index overloads: an `index.aspen.enabled` index's primary is a `DEFAULT` copy and each of its replicas a
  `SEARCH_ONLY` copy (unpromotable, searchable), which Elasticsearch leaves out of the write path, checkpoints and
  retention leases; a separated index's primary is an `INDEX_ONLY` copy (promotable, not searchable: see "Separated
  indexing and search"); every other index's copies are `DEFAULT`, as are the answers of the overloads without the
  index. Elasticsearch refuses to start with two plugins' strategies.
- **Replica recovery (implemented, stage 3).** Elasticsearch's peer recovery of an unpromotable copy, a first
  recovery or a relocation, runs `StatelessUnpromotableRelocationAction` on the target node; the plugin registers
  `TransportAspenReplicaRecoveryAction` for it. On the generic pool, holding the recovery, it checks the request is for
  the shard's current allocation, wakes the primary, on a hot node with serve-first off waits for its local copy (stage
  5, "Serve-first off"), runs the shard's pre-recovery listeners (`preRecovery`), then
  `prepareForIndexRecovery`, moves the recovery state to its translog stage, opens the engine
  (`openEngineAndSkipTranslogRecovery`: an `AspenSearchEngine` on the newest point), and
  `notifyEngineOpenedForUnpromotableRecovery`, checking between steps that the recovery was not cancelled; peer
  recovery then marks it done. It copies nothing (`_recovery` shows 0 files and 0 bytes), never contacts the source
  node, and never reaches `RecoveryTarget`'s file-based bootstrap, whose `createEmptyTranslog` would set a lock token
  and take `write.lock`: a replica's directory never does either (`AspenReplicaSuite` pins it). A failed open fails the
  recovery, and Elasticsearch retries the allocation. The wake (see "Group-wide search idling") is there because an idle
  primary's newest published point may be hours old, and nothing would make a new replica's first searches wait. It has
  the primary publish what it held back, so the engine opens on that, and it comes before the wait for the local copy,
  which is then a copy of the fresh point. It holds no thread. If it fails (but for a primary on an older plugin, which
  never idles: see "Group-wide search idling", "Rolling upgrades"), or takes over 10 s (an unresponsive primary must
  not hold a recovery slot), the recovery goes on, logged at debug, and the engine starts held: the shard's first
  scheduled refresh then wakes the primary, or records a refresh pending that its next search wakes it for. A search
  before that refresh does not wait, and sees the point the engine opened on. The wake of a replica of an index just
  created may fail so, its primary not started, or not yet in the cluster state applied on the replica's node: that
  costs one unneeded wake later, and no harm. A closed index's replica sends a wake too, which is refused at once and
  leaves nothing to hold. In an index with an explicit refresh interval, whose primary never idles while it has
  replicas, no wake is sent.
- **Realtime term vectors on replicas (implemented, stage 3).** A realtime term-vectors or multi-term-vectors request
  that lands on a search replica runs `EnsureDocsSearchableAction` on the replica's node first (fork change), which
  Elasticsearch handles only in stateless mode. The plugin registers `TransportAspenEnsureDocsSearchableAction`: it runs
  where it is called, with the shard number the caller set, and executes Elasticsearch's shard refresh
  (`TransportShardRefreshAction`) for that shard, so the primary refreshes and publishes, then sends the unpromotable
  refresh to every search replica and replies once they show it. It is local by design: the request does not serialize
  its shard number, so the handler registers no transport handler (a plain `TransportAction`) and can never be reached
  over the network, where it would refresh shard 0; Elasticsearch's callers run it through the node client on their own
  node, and the hop to the primary's node is the shard refresh, which carries the whole shard id (`AspenReplicaSuite`
  checks both, with a replica of shard 1 on another node than its primary). Realtime get and multi-get need nothing:
  Elasticsearch already reads them through the primary for a search replica. A primary being handed off to a
  relocation target gets this engine too: its store marked in `AspenHandoffs` (in memory, by `Store` identity, held
  weakly and cleared as the shard closes), `AspenEngineFactory` opens a search engine for it, so
  `IndexShard.resetEngine` closes its `IndexWriter` and releases `write.lock`, which `AspenHandoffs.confirmReleased`
  confirms by taking and releasing it through the store's directory (lucene-aspen lets a directory retake a fence its
  own instance kept after a failed release). It reads the primary's writer-mode directory as a replica reads its own,
  and refuses writes, `_update`'s read and realtime gets with `AlreadyClosedException`, which Elasticsearch takes as the
  shard not being available and retries.
- **Pushed refreshes (implemented; spec `2026-12-21-pushed-refreshes-design.md`).** A search replica learns of new
  data from its primary, as Elasticsearch's stateless search shards learn of each new commit, instead of polling Aspen
  (a file-table listing and a checkpoint read) at every scheduled refresh. The plugin registers its own action,
  `TransportAspenPublishedAction` (`internal:aspen/published`, through `getActions`): its request carries the
  shard id, the primary term and the `SegmentInfos` version of the published point. Elasticsearch's unpromotable
  refresh was not reused: its handler name and request are not plugin API, and its broadcast fails a replica on error.
  The name is in `internal:`, as Elasticsearch's own node-internal actions that this plugin handles are
  (`internal:index/data/read/eds`, `internal:index/shard/recovery/...`): under Elasticsearch security the system
  context's privileges cover `internal:*`, while an `indices:` action whose request is not an `IndicesRequest` may be
  refused, every announcement then failing silently.
  - On the primary's node, the engine's announcer (see "Primary engine") executes it through the node client, in a
    stashed system thread context (the node's own, not the context of whatever request the publishing thread carries,
    such as a user's refresh). It reads the applied cluster state and sends one node-level request
    (`internal:aspen/published[n]`) to each node holding an assigned search copy of the shard
    (`assignedUnpromotableShards`: started or initializing, a relocating copy's target included), each with a 10 s
    transport timeout. It responds once every send has ended (a reply, a failure or the timeout), at once with no
    such node, so the announcer's one-in-flight coalescing holds: a slow or hung replica delays the shard's next
    announcement by at most 10 s, and announcements never pile up behind it. A failed send is logged at debug and
    fails nothing; the primary's refresh never waits on any of this.
  - On a replica's node, the handler runs on the refresh pool. It finds the shard; a missing shard, or an engine that
    is not an `AspenSearchEngine` (a copy still recovering, which opens the newest point as it starts), ignores the
    announcement. Otherwise it records it (`announced`); if it is not shown yet, a searched replica queues a refresh
    (`refreshForAnnouncement`), and a search-idle one (`IndexShard.isSearchIdle`) runs Elasticsearch's own
    `IndexShard.scheduledRefresh` at once: `refreshNeeded` now true, the search-idle shard skips the refresh and records
    a pending one, without reading Aspen (unless it is read by non-realtime gets: see "Group-wide search idling"), and
    its next search waits for a refresh (`ensureShardSearchActive`) that polls. Recording it at once, not at the next
    scheduled refresh, matters: a search arriving in between would otherwise find nothing pending and read the older
    point. Elasticsearch skips the refresh only while the shard is also active, which a replica always is ("Search
    engine", `getLastWriteNanos`), its index has no explicit refresh interval (see "Replicas lag their primary" under
    "Key trade-offs"), and no such get came lately; otherwise it runs the non-blocking `maybeRefresh`, which skips
    behind a poll in flight that may have read Aspen before the publish, and with `refresh_interval: -1` nothing would
    retry. So once `scheduledRefresh` completes (its listener, on response or failure), if the shard recorded no pending
    refresh (`IndexShard.hasRefreshPending`) and the announcement is still unshown (`announcementUnshown`), the handler
    queues `refreshForAnnouncement`. An announcement already shown does nothing. One that reaches a held replica is
    recorded and handled likewise, but a poll it starts ends no wait and leaves the replica held; a scheduled refresh
    that is not skipped (the replica is read by non-realtime gets, or its index was given an explicit interval while it
    was held) wakes the primary, which ends the hold (see "Group-wide search idling"). The handler answers OK in every
    case.
  - Explicit and `wait_for` refreshes typically cost a replica two polls, not one: the primary's refresh publishes and
    announces before Elasticsearch sends its own unpromotable refresh, so the announcement usually arrives first and
    the replica polls on it, then polls again for the unpromotable refresh, which always polls.
  - A lost announcement (network, a node restart, a replica not yet in the applied state) leaves a replica behind by
    at most the fallback interval plus one refresh interval; the next announcement also catches it up, since every
    poll shows the newest point, not the announced one. An announcement is sent only after the primary's publish
    returned, so any poll it starts shows that point or a newer one. The (term, version) order of the "shown" test
    holds within one writer's history: a primary-term change raises the term, and a same-term writer change (a primary
    relocation) flushes before the hand-off, so the new writer continues from a version at least the last published;
    an announcement wrongly judged shown is still caught by the fallback poll. With `refresh_interval: -1` there is no
    scheduled refresh, so no fallback poll: a replica then shows only pushed and explicit refreshes, as that setting
    means on the primary. See "Replicas lag their primary" under "Key trade-offs" for what still polls more than needed.
- **Group-wide search idling (implemented; spec `2026-12-25-group-wide-search-idling-design.md`).** While no copy of a
  shard is searched, its primary skips scheduled refreshes, writing, publishing and announcing nothing for them, with
  search replicas as without. The first search on a replica then waits while the primary refreshes, as a search of a
  search-idle shard waits for a refresh in Elasticsearch. Flushes and explicit and `wait_for` refreshes publish as ever.
  A primary cannot see searches on its replicas, so it asks each one before it idles. Having replicas report their
  searches instead would let one lost report leave a searched replica stale without its knowing; here a lost message
  costs only refreshes, or a longer wait. A replica that agrees is *held*: it completes no waiting search until it has
  woken the primary. The invariant is that a replica whose consent the primary counts is held; one held that the primary
  does not count makes one unneeded wake. Both sides' state (`AspenHoldBack` on the primary, `AspenHold` on the replica)
  is in memory, in the engine, and forgotten with it, so a new primary counts no consent. The two actions run in the
  node's system context and are named in `internal:`, as `internal:aspen/published` is.
  - *Asking* (`TransportAspenHoldBackAction`, `internal:aspen/hold_back`). A scheduled refresh of the primary that has
    something to refresh, and finds a search copy without a counted consent, starts asking each such copy, by its
    allocation id, and runs without waiting; a later one, with every consent in, is skipped if the primary itself is
    search-idle. One ask per copy is in flight, for at most 10 s. While the primary's own copy is searched the action
    refuses on its node, sending nothing: the primary refreshes anyway, and a held replica's next search would only be
    slower. A refusal by a copy that is being searched, or read by gets (below), says how long until it could be
    neither, and it is not asked again before: a searched replica costs about one small message per
    `index.search.idle.after` (30 s by default), and only while there are writes. After any other refusal, a failure or
    a timeout, it is asked again at the next scheduled refresh.
  - *Consenting.* The copy's node, on the refresh pool, refuses unless it has that allocation of the shard, with an
    `AspenSearchEngine` that is not a handed-off primary's, search-idle, not read by gets (below), and with no wake
    under way, and unless the ask comes from the active primary's node in the cluster state it has applied (see
    "Races"). Otherwise it marks the engine held and runs `IndexShard.scheduledRefresh`, which finds a refresh needed,
    skips it and records it pending. It consents only if the refresh is then pending, the shard is still search-idle and
    unread by gets, and no wake has begun since the mark. The pending refresh is what makes the next search wait. It
    also keeps the `can_match` phase from skipping the shard, which it otherwise may when a query's date range (the only
    range queries it checks this way) lies outside the dates the shard shows.
  - *Gets.* Elasticsearch neither counts a non-realtime get or multi-get on a replica as a search nor makes it wait for
    a refresh, so a replica read only by them would look idle, and stay old, for good. Its engine therefore records
    when it served the last one (`timeSinceGet`), whatever it found, and for `index.search.idle.after` from then
    `allowSearchIdleOptimization` is false: the scheduled refresh runs, waking the primary first if the replica is held,
    instead of only being recorded pending. An ask meanwhile is refused before the engine is marked held, with the
    longer of the search's and the get's remaining delay. So the first such get after a quiet spell may be old, and
    the replica catches up within about one refresh interval. Realtime gets do not count, though one that the
    primary's translog does not answer ends on the replica's engine: they are current anyway, and would keep a shard
    that is written and read by id, but never searched, refreshing for nobody.
  - *Held.* A held replica stays so through publishes, announcements and explicit refreshes (but an announcement to one
    read by gets runs a scheduled refresh that is not skipped, and wakes the primary: see "Gets"). A poll that begins
    while it is held shows what it finds, but tells Elasticsearch's refresh listeners only of the location covered
    before: it completes no waiting search and leaves the pending refresh pending, since the primary may have writes it
    has not published. Term-and-generation listeners do complete, as each follows a refresh of the primary.
  - *Waking* (`TransportAspenWakeAction`, `internal:aspen/wake`). `maybeRefresh` on a held engine, which a search of the
    idle shard calls, or the scheduled refresh of a shard being searched or read by gets, sends a wake to the active
    primary's node and returns at once. There, on the refresh pool, a started primary drops the copy's consent, voids an
    ask to it still in flight, refreshes, blocking, and answers the term and version of its newest published point; it
    fails if the refresh's publish did. The replica then is no longer held, records the point as an announcement, and
    polls, blocking (a poll in flight may have read Aspen too early), which completes the waiting searches. One wake is
    under way per engine, and searches that come meanwhile share it. An attempt that fails, or takes over 30 s, is
    repeated a second later, until one succeeds or the engine closes: the replica stays held, and its searches wait. If
    only the poll fails, the point stays an unshown announcement, polled for at the next scheduled refresh.
  - *Races.* The consent is dropped before the wake's refresh, so a write that refresh misses is published by the next
    scheduled one. A consent given before a wake but arriving after it is ignored, as its ask was voided. An ask that
    arrives during a wake, from its start until its success is applied, is refused: that success would end the new hold
    too, while the primary counted the consent, and the replica would stay stale. An ask from a relocation's target is
    refused until the replica's node has applied the target's start: until then the replica's wake would go to the
    source, and a source on an older plugin would end the hold (below) while the target counted the consent.
  - *Rolling upgrades.* A node whose plugin is older than this feature knows neither action. An older replica fails its
    primary's ask, so a newer primary does not idle while it has one. An older primary asks nobody and never idles while
    it has search copies, so it holds nothing back. A replica held when its primary comes to be on such a node, or
    whose recovery failed to wake it, has its wake answered by `ActionNotFoundTransportException`
    (`TransportAspenWakeAction.isUnknown`). That ends the hold as a success does, with no point to record: the replica
    polls, which completes the waiting searches, and does not try again. A recovery's wake answered so counts as done,
    and the engine does not start held. So shards idle as a group once their primary and every replica are on upgraded
    nodes.
- **Replica moves (implemented, stage 3).** A search replica moves like any shard (a reroute `move`, an exclusion
  filter, the balancer, a node replacement): its relocation target recovers through
  `TransportAspenReplicaRecoveryAction` as a first replica does, opening the index in place and copying nothing
  (`_recovery` shows 0 bytes), and the source closes its engine once the target has started.
- **Primary relocation (implemented, stage 3).** A started primary moves like any shard (a reroute `move`, an
  exclusion filter, the balancer, a node replacement), copying nothing and keeping its primary term: the source hands
  its Aspen index over to the target, which opens it in place. `AspenDirectoryFactory` declares
  `sharesStoreAcrossCopies()`, so the fork sends the relocation to `StatelessPrimaryRelocationAction` on the target
  node, which the plugin handles with `TransportAspenPrimaryRelocationAction` and two transport actions of its own,
  all on the generic pool:
  `internal:index/shard/recovery/aspen_primary_relocation/start`, handled on the source, and
  `internal:index/shard/recovery/aspen_primary_relocation/handoff`, handled on the target.
  - The target, holding the recovery, checks the request is for its allocation, on a hot node with serve-first off
    waits for its local copy (stage 5, "Serve-first off"; the source keeps taking writes meanwhile), runs
    `prepareForIndexRecovery` and sends the start request to the source, a child of the recovery's task.
  - The source waits until it has applied the target's cluster state and checks the shard is a primary relocating to
    the target's node. It then pre-flushes with nothing blocked (`AspenPrimaryEngine.prepareForRelocation`: a flush,
    not forced, and a refresh, which publishes and warms as any refresh; a failure aborts the relocation, the source
    keeping its writer), as Elasticsearch's stateless relocation does, so the flush under the block below has only
    what arrived meanwhile left to commit. It checks the routing again (a primary relocating to the target's node, as
    the request's target allocation: a cancelled relocation started again to the same node has a new one), since
    `relocated` checks it only once it holds every permit, and a relocation cancelled during a long pre-flush would
    otherwise block the index's writes for nothing. Then it calls `IndexShard.relocated`, which blocks every
    operation. With every permit held:
    `AspenPrimaryEngine.prepareForHandoff` (flush, refresh, the point published; a refusal aborts the relocation and
    the source keeps its writer); then the swap: the store marked in `AspenHandoffs`, `IndexShard.resetEngine` to an
    `AspenSearchEngine` (closing the `IndexWriter`, releasing `write.lock`) and `AspenHandoffs.confirmReleased`. It
    then sends the hand-off: the primary context, with the target's checkpoint entry replaced by a copy of the
    source's own (as `relocated` hands it out, the target's entry is the initializing one, which a peer recovery would
    mark in sync from phases this hand-off skips; the target opens exactly the source's flushed commit), and the
    retention leases, after the target node's peer-recovery retention lease is replaced by a clone of the source's.
  - The target runs its pre-recovery listeners, takes the leases (`updateRetentionLeasesOnReplica`), moves the
    recovery through its stages, opens its engine (`openEngineAndSkipTranslogRecovery`: `AspenEngineFactory` sets the
    unchanged term as its token and takes the released `write.lock` at once; the translog holds nothing past the
    commit) and activates the primary context. Its reply completes the hand-off; Elasticsearch takes the source out of
    primary mode and releases its permits, and peer recovery marks the target's recovery done.
  - From the mark on, any failure on the source (the swap, the release, the hand-off refused or lost) fails the source
    shard (`failShard`) before `relocated` hears of it: the source cannot tell whether the target took the lock, so the
    cluster reallocates the primary at a higher term, which takes it from either. Should `relocated` itself fail after
    a successful hand-off (its last check under the shard's mutex finds the relocation cancelled or the shard closing,
    and it puts the source back in primary mode), the plugin's outer listener fails the swapped source too, before
    replying; each source is failed once.
  - The source answers searches from its search engine until the cluster state removes it. Search replicas need
    nothing: the primary context carries them into the target's replication group, and they read what the target
    publishes. `_recovery` shows 0 files and 0 bytes for the target (`AspenMoveSuite`).
  - The window between the hand-off and the target's start: once `relocated` returns, the source is out of primary
    mode but the cluster state still routes to it as the started primary, until the target's recovery is done and the
    master starts it. Every operation reaching the source then gets a failure Elasticsearch retries (shard not
    available), never a permanent one or an answer from the source's frozen point, which misses what the target
    acknowledges as soon as coordinators route to it (a coordinator or the source's node may still be a cluster state
    behind). Writes are refused by the permit check (`ShardNotInPrimaryModeException`) and retried at the next
    cluster state. `_update` reads on the primary without a permit (`getForUpdate`), and a realtime get or multi-get
    reads the primary's engine directly, or, through a search replica, from the primary's node
    (`getFromTranslog`): the handed-off search engine refuses all three with `AlreadyClosedException`, so `_update`
    is retried at the next cluster state, a get on the source moves on to another copy, and a replica's get from the
    translog is retried at the next cluster state, reaching the target once it is started. A realtime get pinned to
    the source (`preference=_only_nodes:<source>`) has no other copy to move on to: it fails with
    `NoShardAvailableActionException` in the window, which the client sees (Elasticsearch does not retry it), the one
    exception to the rule above. A non-realtime get and searches still answer from the source's point. Tested by
    holding the target's recovery once the source replied (`AspenRelocationFailureSuite`): a write, an `_update` and
    realtime gets on the source and through a replica wait in the window, then succeed with the latest values.
  - The hand-off is bounded: the source's writes are frozen until the target replies, so the source sends it with
    `indices.recovery.internal_action_timeout` (15 minutes by default, as for peer recovery's own internal requests).
    A target that is connected but never answers then fails the source shard like any other failure after the swap,
    and the primary returns at a higher term. The bound starts once `relocated` holds every permit: before that,
    `relocated` waits for the operations in flight to release theirs (up to 30 minutes, after which Elasticsearch
    fails the shard). A stock peer recovery runs that wait inside its `CancellableThreads`, so cancelling the recovery
    interrupts it; the hand-off's start handler is not on such a thread, so a cancel does not cut the wait short. It
    matters only when an operation in flight is itself stuck (a write waiting on an unreachable Aspen, say): the
    relocation waits for it, as it would for any in-flight operation.
  - The write pause: writes wait from the moment `relocated` blocks new operations (and waits for those in flight)
    until the target replies. The pre-flush keeps the flush under the block small: moving a primary holding 20,000
    unflushed documents (in-memory Aspen, median of 3), the hand-off's flush took 11 ms instead of 490 ms and the
    whole pause 63 ms instead of 564 ms; the rest of the pause is the swap (its search engine's first warm) and the
    hand-off's round trip. The source logs each phase's duration at debug when a relocation ends (pre-flush, permits,
    hand-off flush, swap, reply), a phase that failed with how long it ran and one not reached as `-`; reporting
    them never keeps the relocation from completing. Measured by `AspenMoveSuite`'s "measure:" test, run with
    `ASPEN_MEASURE_RELOCATION=true` (the spec `docs/superpowers/specs/2026-12-20-flush-before-relocation-design.md`).
- **Aborted relocations and failover (implemented, stage 3).** How a primary relocation ends when it fails
  (`AspenRelocationFailureSuite`):
  - Before the swap (the start refused, the pre-flush failing, the relocation cancelled during it,
    `prepareForHandoff` refusing): nothing was released. `relocated` aborts and releases the permits (or, before it
    is called, nothing was blocked); the source keeps its `AspenPrimaryEngine` and its writer, at the same term, and
    goes on taking writes. Elasticsearch fails the target's recovery and may try the move again, as for any recovery.
    What the pre-flush refreshed stays visible to searches, as after any refresh, even on an index with
    `refresh_interval: -1`, which otherwise shows new documents only when asked to refresh.
  - After the swap (the release failing, the target failing to open, the hand-off or its reply lost or timed out): the
    source fails the shard before `relocated` hears of it, and Elasticsearch fails the relocation target with it. The
    primary returns at a higher term (one higher when it is placed in the same allocation round), takes `write.lock` at
    once from any holder at the old term, and replays the translog: every acknowledged document is there. A failed
    release of the writer's lock as the old engine closes is only logged (by `InternalEngine`): `confirmReleased` then
    takes the fence the source's directory left unreleased again at once (lucene-aspen lets an instance retake its own
    fence when it holds no live lock of that name) and releases it, and the move goes on. A failed release in
    `confirmReleased` itself fails the shard before any hand-off is sent, so the target never takes, nor waits for, a
    lock the source may still hold. Failing rather than reopening a writer on the source is deliberate: the
    source would take `write.lock` at the same term, waiting the directory's `lockWait` under `engineMutex` if the
    target held it; failing costs a failover's few seconds, only on a hand-off aborted after the swap.
  - The late cancel: `relocated` checks the relocation once more under the shard's mutex after the hand-off succeeded
    (`verifyRelocatingState`). If the relocation was cancelled meanwhile, it puts the source back in primary mode and
    releases the permits before the plugin's outer listener can fail the shard, so writes queued during the hand-off
    run on the source's search engine. It refuses each with `AlreadyClosedException`, a shard-not-available failure
    that the replication layer retries on the primary the next cluster state names, bulk items included; the outer
    listener then fails the shard, and the queued write is acknowledged by the primary returned at a higher term
    (tested with a bulk request queued during the hand-off and a reroute `cancel` in the gap). No fork change is
    needed for this gap. One residual: a bulk `update` item in that gap reads through `getForUpdate`, whose
    `AlreadyClosedException` `TransportShardBulkAction` turns into an item failure (`UpdateHelper.prepare`'s failures
    are item failures) rather than a retry: the client sees a failed item, as from a stock primary failing under a
    bulk. A single `_update` is retried.
  - Closing or deleting the index mid-relocation, before or after the swap, never hangs: a close waiting for the
    source's permits proceeds once the hand-off ends; the closed shards take `write.lock` without waiting; the
    reopened index has every document; a deleted index leaves no Aspen index.
  - Failover meets relocation: the target's node lost right after the move fails over from the target, the source's
    node lost mid-relocation (after the swap) fails both; either way the primary returns at a higher term with every
    acknowledged document.
- **Allocation (implemented, stage 2; moves since stage 3).** The `aspen` existing-shards allocator, which declines
  every shard so the balancer places it on any eligible node at once. The plugin's one decider, `AspenCopiesDecider`,
  concerns separated indices only (see "Separated indexing and search"). Elasticsearch's own deciders keep their rules
  (a primary being snapshotted stays, the throttling deciders bound concurrent relocations, the disk threshold decider
  charges an Aspen shard's local size).
- **Failures with replicas (implemented, stage 3).** A replica's node lost: the replica is reallocated on another node
  at once and reopens there (nothing to copy, nothing delayed); its primary keeps its term. The primary's node lost:
  Elasticsearch unassigns the primary and, as it cannot promote a `SEARCH_ONLY` copy, every replica of the shard with
  it (`UNPROMOTABLE_REPLICA`); the `aspen` allocator places the primary on another node at once, at a higher term, it
  takes `write.lock` and replays the translog with no acknowledged document lost, and the replicas are reallocated and
  reopened once it has started. Searches on that shard fail meanwhile (the gap `Backlog.txt` item 1 would close).
  Aspen unreachable from a replica's node: its search engine keeps the reader it showed and no shard fails; each poll
  fails with a warning until Aspen answers, then it catches up. A search needing a block the node does not hold
  locally can fail until Aspen answers. A replica's open that fails
  (Aspen unreachable when it is allocated) fails its recovery, and Elasticsearch retries the allocation.
- **Closed indices with replicas (implemented, stage 3).** A closed index's copies run Elasticsearch's `NoOpEngine` (a
  `ReadOnlyEngine`), whatever the engine plugin says, and it asks the store for `write.lock` on every copy. A replica's
  `AspenShardDirectory` answers that with a lock guarding nothing (Lucene's `NoLockFactory`), never reaching Aspen:
  through Aspen, at no token, it would be refused while the primary holds the index at a higher term, failing the
  replica. A closed index with replicas goes green; reopened, its replicas search again. The local lock is safe because
  a replica's directory refuses every write (`createOutput`, `createTempOutput`, `rename`, `deleteFile`) with an
  `IOException` naming the search replica (a corruption marker, `Store.markStoreCorrupted`'s, with Elasticsearch's
  `ImmutableDirectoryException`, which the store logs at debug, so a corruption a replica finds is reported as itself,
  by the engine's failure, not as the refused marker): lucene-aspen fences writes only through a held `write.lock`, so
  an `IndexWriter` or a store operation on a replica (`bootstrapNewHistory`, `markStoreCorrupted`, ...) would otherwise
  change the primary's live index. Before the local lock, Aspen refused such a writer at `write.lock`; now the directory
  refuses it at its first write (tested in `AspenDirectoryFactorySuite`).
- **Caches and warming (implemented, stage 4: see "Caches and warming"); hot and warm tiers with disk accounting
  (implemented, stage 5: see "Hot and warm tiers").**

## The translog (implemented, stage 1)

Ported from lucene-aspen-opensearch's translog (its records, locations over log positions, trim markers, oversized
operation chunks, snapshots, retention, the global-checkpoint record, locks and failure), onto the fork's
`EngineTranslog`. The decisions are in `docs/superpowers/specs/2026-12-18-translog-design.md`; where it and this
section differ, this section is current.

- **Pieces.** `AspenTranslog` is the `EngineTranslog` over an `AspenLog` named `translog` in the shard's
  `AspenDirectory`, whose history id is the translog UUID. `AspenTranslogProvider` is the `TranslogProvider`: it opens
  an `AspenTranslog`; reads the newest global-checkpoint record through a read-only walk back from the log's tail;
  creates an empty translog by setting the directory's lock token to the primary term, taking `write.lock`, writing a
  global-checkpoint record and trimming before it; reads stats; and trims a closed shard's log (for `NoOpEngine`) by
  writing a new global-checkpoint record, under the `write.lock` the `NoOpEngine` holds at the directory's token, which
  the directory factory set to the shard's primary term; a trim whose term is above that token writes nothing and
  fails. It refuses a store whose directory is not an `AspenDirectory`.
- **Records.** Each operation (index, delete, no-op) is one log record; a record larger than the log's limit is split
  into chunks. Trim markers record `trimOperations`. Global-checkpoint records carry the global checkpoint, the
  primary term and the generation. An operation's `Translog.Location` carries the generation, the log position packed
  into `translogLocation` (segment in the high 32 bits, offset in the low 32) and the record's size, so locations order
  as the log does, across reopens too.
- **Batched records.** Elasticsearch writes a sub-batch of index operations as one
  `IndexOperationBatch.TranslogRecord`, whose location covers the whole batch. It is stored as its own record kind,
  holding Elasticsearch's own serialized form of the batch (no copy of the format), chunked like an operation when it
  is large. The operation index holds every row with a sequence number (indexed and no-op rows; preflight errors have
  none), so retention, replay, `getMaxSeqNo` and the persisted-sequence-number consumer see each row.
  `readOperation(location, rowIndex)` returns one row, a batch read without a row fails as `Translog`'s does, and
  snapshots yield a batch's rows as single operations.
- **Generations.** `InternalEngine` decides flushes and trims by generation, where the OpenSearch port used the log
  segment as the generation and never rolled, which here would leave the flush condition stuck while operations share
  a segment. So `AspenTranslog` keeps a counter of its own, recorded in every global-checkpoint record. A new translog
  writes generation 1; on opening, the counter starts one above the newest record's generation, read by the tail walk
  before `InternalEngine` takes `write.lock` (it asks for the generation first), and raised if the full load of the log
  finds a higher one. `rollGeneration` increments the counter and then syncs, so the roll's global-checkpoint record
  carries the new generation and nothing is left to sync after it, as with `Translog`; a sync writes a record when only
  the generation changed. `shouldRollGeneration` compares the current generation's bytes with
  `index.translog.generation_threshold_size`. Each indexed operation has its generation, which gives
  `getMinGenerationForSeqNo` and `sizeInBytesByMinGen`. Generations never go back, which matters because a location
  can outlive its translog: the engine merges queued syncs by the greatest location, and an engine reset (stage 3) can
  hand them to a new translog. Retention is by the deletion policy's safe-commit local checkpoint; generations only
  shape the flush decisions and stats.
- **Flush threshold cap.** `totalDiskSpace` reports the local file store under the shard path, as `Translog` does,
  though the translog keeps nothing there. `InternalEngine` uses it only through `IndexSettings.getFlushThresholdSize`,
  which caps `index.translog.flush_threshold_size` at 1% of that disk with a 10 MB floor: a small local disk can only
  lower the threshold, so an Aspen shard flushes more often there, never less. No fork change is needed.
- **Durability.** An append joins the log's open batch; `ensureSynced` waits until a global-checkpoint record after
  the location is durable in Aspen, so under `index.translog.durability: request` a write is acknowledged only once
  its batch is. `close` syncs first what was added before it. A write can ask for its sync when the translog has
  already ended: the log broke under another write or the sync of the global checkpoint; or the engine failed, which
  closes the translog without waiting for running operations, and the write was added after the last record `close`
  waited for, or that wait was interrupted. `InternalEngine` takes `AlreadyClosedException`, which every other call
  then gets, for "everything was synced as it closed" and acknowledges the write. So `ensureSynced` decides by the
  write, not by how the translog ended: one not known to be durable fails with an `IOException` (its batch may still
  commit, as with any failed write), a durable one is acknowledged. A sync of only a newer global checkpoint still
  gets `AlreadyClosedException`, as no write depends on it.
- **Fencing.** `AspenEngineFactory` sets the directory's lock token to the config's primary term and takes and
  releases `write.lock` before `InternalEngine`'s constructor, which reads the last commit and opens the translog before
  its `IndexWriter` takes `write.lock`: a live older writer could otherwise commit and trim the log after that read,
  and the new engine would start from a stale commit with operations missing. A higher term takes the lock at once
  (lucene-aspen's token rule); the same term waits for a crashed writer's lease (the directory's `lockWait`); a lower
  term fails with `LockSuperseded`. The fenced writer's next append, sync or commit fails; the failure becomes the
  translog's tragic exception and fails that write. Its engine fails at its next operation, which meets the tragic
  exception, as with Elasticsearch's translog. The reads between that release and the `IndexWriter` are not under the
  lock, but the directory's settled reads (see "Shard to Aspen index") miss no commit made before the fence.

## The store (implemented, stage 2)

Stage 2 makes an Aspen index usable on its own, with no moves until stage 3 brought copy-free relocation; stage 3's
copy-free search replicas lifted its replica refusal, and its replicas and primaries move copy-free. Spec:
`docs/superpowers/specs/2026-12-18-store-design.md`.

- **Settings and defaults.** `index.aspen.enabled` (boolean, index scope, final, and `UnmodifiableOnRestore`, a fork
  property: a restore can neither flip nor remove it). For an index that enables it, the plugin's `IndexSettingProvider`
  adds `index.store.type: aspen` (when unset), `index.allocation.existing_shards_allocator: aspen`,
  `index.unassigned.node_left.delayed_timeout: 0` and `index.number_of_replicas: 0` (when unset). A separated index
  (`index.aspen.primary_searchable: false`, below) gets 1 replica instead, and `index.write.wait_for_active_shards: 0`
  (when unset). A template may enable Aspen alone. Indices without it, system indices included, get nothing, unless the
  cluster state is in Aspen (see "Every index in Aspen"). A data stream's failure store is such an index even when its
  template enables Aspen, as Elasticsearch does not apply that setting of a template to it. The `aspen`
  allocator also gives the index a 5 s `index.refresh_interval` default (fork change 15) instead of 1 s; the provider
  does not write the setting, which would make it explicit and stop an idle primary from skipping refreshes.
  `index.aspen.replica_fallback_poll_interval` (time, index scope, dynamic, default 30 s, at least 1 s; read by each
  search engine at each scheduled refresh) is the longest a search replica goes without polling Aspen while nothing is
  announced to it, the fallback for a lost announcement (see "Pushed refreshes"); in practice the poll runs at the first
  scheduled refresh after it has passed. A setting rather than a constant, so tests can shorten it and operators can
  trade Aspen load against the cost of a lost announcement.
- **Refusals.** Refused at creation, and on settings updates of open and closed indices as said below:
  `index.store.type` other than `aspen` (or an explicit empty one) with Aspen enabled, `aspen` without it; an
  existing-shards allocator other than `aspen`; `auto_expand_replicas` (a non-goal: set `index.number_of_replicas`);
  a split or clone whose source or target is an Aspen index, and a shrink between an Aspen index and a plain one (see
  "Shrink"); `index.aspen.primary_searchable: false` without
  `index.aspen.enabled`, or with 0 replicas (on a restore too). Replicas are accepted, at creation and on
  updates, since stage 3's copy-free search replicas. Elasticsearch validates a create request's raw settings before
  providers run, so the auto-expand check cannot be a dependent validator on `index.aspen.enabled`; it runs in
  `onIndexModule` (creation, closed-index updates) and as an update-consumer validator on the setting (open-index
  updates). The resize checks run first, so a resize target that inherits Aspen settings is refused as a resize.
- **An Aspen index keeps its store type and allocator.** `onIndexModule` accepts an index with `index.aspen.enabled` and
  no store type or allocator, since Elasticsearch validates templates with such temporary indices. A settings update
  could unset both: neither setting is dynamic, but a closed index and `reopen=true` take such settings, and a wildcard
  (`index.allocation.*: null`) takes private ones. The index's data would stay in Aspen with nothing to look for it
  there, and a shard never yet assigned would keep its documents on a node's disk. So an update that removes or changes
  either is refused, naming the setting, with the cluster state in Aspen or not
  (`AspenStoreSettings.refuseMarkChanges`). The validator is a grouped update consumer on the index's scoped settings,
  as one setting's consumer must be on a dynamic setting. It runs only for a change, on the master before it accepts
  the update, so templates are not affected. `index.aspen.enabled` and `index.aspen.primary_searchable` are final, which
  wildcards respect. `index.unassigned.node_left.delayed_timeout` may be changed or removed: failover then waits for it
  (1 minute by default), and nothing is lost.
- **An index that lost one before this was refused** stops no node from starting and no state from being applied, and
  its other settings can be updated. Without the store type its shards fail to open, being looked for on local disk,
  until an update with `reopen=true` (or on the closed index) sets `index.store.type: aspen` again, which brings back
  every document in Aspen. Without the allocator an assigned shard goes on working in Aspen, but once unassigned it
  is red after a restart of its node or the loss of it (`no_valid_shard_copy`). An update cannot set that setting, as
  it is private: reindex the index while it works, or restore a snapshot of it with the allocator in `index_settings`.
- **One Aspen client per node.** Node settings `aspen.client.config` (a path under the config directory; one outside
  fails startup), `aspen.index.metadata_allocator` and `aspen.index.content_allocator` (`pool:<uuid>` or
  `group:<uuid>`, required with a client), `aspen.index.chunk_size` (8 MB). `createComponents` validates them and
  connects in the background (retries from 5 s): an unreachable Aspen system fails only Aspen shards, until it is
  reachable, and then until Elasticsearch retries their allocation: after `index.allocation.max_retries` (5) failures
  a shard stays unassigned until `_cluster/reroute?retry_failed` or a node joining or leaving the cluster, which
  reset the count. A node without `aspen.client.config` fails its Aspen shards with a message naming the setting; its other
  shards are unaffected. Leases name the node id; `lockWait` is `leaseExpiry + leaseRenewInterval`.
- **Shard to Aspen index.** `AspenDirectoryFactory` (store type `aspen`) opens, or creates, the Aspen index
  `elasticsearch/<index UUID>/<shard number>`; an index UUID is never reused, so names do not collide across an
  index's lifetime or across clusters sharing an Aspen system. A restore over a closed index keeps its UUID, so it
  restores into the same Aspen indexes. A replica routing opens the same index without ever creating it (a replica
  allocated before its primary's index exists fails, and its allocation is retried) and sets no lock token: a replica
  never writes.
- **Which commit a shard reads.** An ordinary Aspen read can miss a commit that some stores have not applied yet.
  lucene-aspen's reads are settled, missing none, under `write.lock`, but Elasticsearch reads a primary's last commit
  several times before its `IndexWriter` takes it. So a primary's directory (a relocation target's and an index-only
  primary's included) is opened with `settledReads`, which settles them without the lock (`AspenPrimaryReadsSuite`). A
  search replica's is not: it polls, so the next poll finds what one missed, and it must not wait for a silent store.
  The search engine that a hand-off leaves on the old primary keeps that primary's directory, so it polls with settled
  reads until the shard closes.
- **No Aspen I/O on the cluster applier thread.** `newDirectory` runs there, and a node still applying a cluster state
  after `cluster.follower_lag.timeout` (90 s) is removed from the cluster, its other indices with it. So it only makes
  its check (a node without `aspen.client.config`) and returns an `AspenShardDirectory` over an
  `AspenPendingDirectory`, whose open runs on the factory's own daemon threads: up to 30 s waiting for the node's
  connection (`aspenConnectWait`; one wait shared by every shard opened meanwhile, so a node given many shards while
  Aspen is unreachable holds one thread for it), then opening or creating the index and its directory, each Aspen step
  bounded by `ioTimeout` and the whole open by four of them and a lease's expiry (an open past that fails, and a
  directory it opens late is closed), so a recovery never waits for good; an interrupted wait fails with an
  `IOException`, the thread's interrupt kept. The shard's first use waits for it: its recovery, on the generic pool. A
  failed open fails that recovery with an `IOException` naming the index, so Elasticsearch's allocation retries try
  again, as for any failing store. The open sets the directory's lock token to the shard's primary term from the index
  metadata before anything can use it, so every write the shard makes is fenced at that term: an empty store's first
  commit and a restore's files, before the engine starts, as well as the engine's own. A shard's recovery holds its
  store open while it waits, so Elasticsearch closes the store of a shard removed meanwhile (its index deleted, say)
  only once the open completes: an `IndexEventListener` therefore abandons the pending open as the shard is closed
  (`beforeIndexShardClosed`). An abandoned open never creates the shard's Aspen index, so a shard deleted meanwhile
  leaves none behind, and the calls waiting for it fail at once, so the recovery ends and frees its recovery slot; an
  open that completes anyway is closed with the store, releasing its lease. Size estimates never wait: the data-set
  size is 0 until the open completes. Elasticsearch itself read the other shards' store stats on the applier thread
  when placing a new shard (`IndexService`'s average shard size), which listed their files in Aspen; the fork now
  reads only their sizes there (`docs/ElasticsearchForkDesign.md`). `AspenApplierSuite` checks that no Aspen call is
  made on an applier thread across creation, indexing, a restart and deletion, that a node given 20 Aspen shards whose
  opens hang keeps applying cluster states, and that an index deleted while its shard's open hangs leaves no Aspen
  index once the open goes on. lucene-aspen-opensearch still opens on its applier thread, within 2 s and 10 s bounds.
- **No local shard folders.** The directory is wrapped in `AspenShardDirectory`, a `ByteSizeDirectory` reporting the
  shard's bytes on the node's disk (`estimateSizeInBytes`, which disk accounting charges to the node) and the index's
  full size as its data-set size. On a warm node the bytes on disk are 0: store stats show `size_in_bytes` 0 and
  `total_data_set_size_in_bytes` the index's size, and `ClusterInfo`'s shard sizes, and so the disk threshold
  decider's expected shard sizes, are the 0, so a warm Aspen shard never counts against a node's disk. On a hot node
  they are the mirror's local bytes (see "Hot and warm tiers"). `ClusterInfo`'s data-set sizes are the index's size.
  No `index/` or `translog/` folder is made under a shard path (tested, and checked against a real Aspen system); a
  hot shard's only local folder is its mirror's, `aspen-mirror`.
- **Allocation.** `AspenShardsAllocator` (`aspen`) declines every shard (`NOT_TAKEN`, no shard-listing fetches), so
  the balancer places it on any eligible node at once, under every decider. Every placement of a primary from
  unassigned raises its term, so the new holder takes `write.lock` at once by lucene-aspen's token rule, without
  waiting for an earlier holder's lease: a restarted node's shards, a crashed node's primaries (placed on the other
  nodes at once, with `node_left.delayed_timeout` 0), a forced empty primary, a restore and a reopened closed index.
  The fork's in-sync check accepts these primaries' fresh allocation ids. A lost primary is never force-allocated:
  while every node's deciders refuse it, it stays unassigned. Reroute's `allocate_stale_primary` opens the shard's Aspen
  index as it is, with every acknowledged document. One gap is known there: if the old primary is still alive and
  flushes between the read of the last commit and the new history's commit, the new history starts from the older
  sequence numbers and assigns some of them again, and a later recovery can then drop an acknowledged update as older
  than the document it replaced. `allocate_empty_primary` empties it (the new primary's empty
  commit, at its higher term, replaces the index's contents), so it discards the data, as its name says. A restore's primary is placed at once too:
  with the disk threshold decider on, the restore allocated without a size gate (tested).
- **Primary moves (implemented, stage 3).** A started Aspen primary moves copy-free (see "Primary relocation"
  under the plugin): exclusion filters, reroute `move`, the balancer and a node replacement all move it, and a
  restarted node gets its share of primaries back by rebalancing (tested). Stage 2's `AspenMoveDecider`, which refused
  such moves until then, is gone. Search replicas move copy-free too (see "Replica moves").
- **Closed indices.** Closing an Aspen index gives each shard a `NoOpEngine` over a directory the factory opened at the
  shard's term; its translog trim writes under that `write.lock` and refuses, writing nothing, if the directory's
  token were below the term. A closed index opens again with every document, after a crash of its holder too.
- **Deleting Aspen indexes.** Driven only by the elected master, from cluster state, so it survives crashes and master
  failover; a node dropping a shard deletes nothing. Every node registers an `AspenIndexCleaner` (a
  `ClusterStateListener`, in `createComponents`), which acts only while its node is master:
  - Index tombstones carry no shard count, so each project keeps a `Metadata.ProjectCustom`, `AspenDeletions` (type
    `aspen_deletions`): its deleted Aspen indices awaiting deletion, as index UUID to shard count, with x-content
    `{"pending": {"<uuid>": <shards>}}`, removed from the project when its last entry goes. Context `API_AND_GATEWAY` (persisted across full cluster restarts, shown by
    the cluster state API, not in snapshots); registered through `getNamedWriteables` and `getNamedXContent`. Its
    minimal transport version is `TransportVersion.minimumCompatible()`: a plugin cannot generate one of its own, so
    a change of its wire format needs a new custom type. Every node of a cluster carrying it must run the plugin.
  - When an applied state deletes Aspen indices (open or closed), the cleaner submits a task adding them to their
    project's entry, skipping any whose UUID is an index of that project again. Tasks go through one batched queue
    (`createTaskQueue`, as Elasticsearch requires of new code). `NotMasterException`, or any failure once the node is
    not master, ends it (the known gap below); other failures are resubmitted after a backoff (1 s doubling to 30 s),
    never at once.
  - A pending entry whose UUID is an index again (a dangling index imported) is dropped, and its Aspen indexes kept.
  - For each other pending entry, on the `generic` pool, it deletes `elasticsearch/<uuid>/<n>` for every shard
    (`NoSuchIndex` counts as done): unforced, retried every second while `IndexInUse` (a closing shard, or a crashed
    node's lease until it expires), until `leaseExpiry + 5 s` after this master first saw the entry, then forced,
    fencing any straggler. Other failures, an unreachable Aspen system included, are retried with backoff. When every
    shard is done it logs `deleted the Aspen indexes of index [<uuid>]` at info and removes the entry. A new master
    processes every entry already pending, with its own clock for the force deadline.
  - Projects: the custom and the cleaner work per project, but the tests run only the default project; other projects'
    paths are untested.
- **Snapshots and restores.** Elasticsearch's own snapshot code reads the primaries' commits from Aspen; a restore under
  a new name writes new Aspen indexes through the store's `AspenDirectory`, and one over the closed original writes
  into its Aspen indexes (same UUID), leaving the documents of the snapshot only. A restore that changes or removes
  `index.aspen.enabled` is refused by Elasticsearch before any index is made (the fork's `UnmodifiableOnRestore`). One
  that changes `index.store.type` of an Aspen snapshot's index, or removes it (`ignore_index_settings`), is refused
  before any index is made by the plugin's restore validator (`AspenStoreSettings.checkRestore`, through the fork's
  `RestoredIndexMetadataValidator`), naming the index and the store type; likewise its existing-shards
  allocator. So is a plain index's snapshot restored with store type `aspen` (only an index's creation sets
  `index.aspen.enabled`); any other store type change of a plain index is accepted. Tested in `AspenSnapshotSuite` and
  against a real Aspen system.

Known gaps, left open (the remedy for the first two is an orphan sweep by the master, deleting any
`elasticsearch/<uuid>/*` Aspen index whose UUID is neither an index nor pending; it needs lucene-aspen's registry
listed by prefix):
- **A master crash between the deletion and its entry.** If the master fails after the index deletion commits but
  before the entry's task commits, the index's Aspen indexes are leaked: the next master applied the deletion as a
  follower and does not see it again.
- **A shard opened from a stale cluster state.** `newDirectory` creates a shard's Aspen index when it finds none, so a
  node creating a shard from a state older than the deletion, after the cleaner deleted that Aspen index, leaves a
  fresh empty one. Only a node lagging the deletion by more than `cluster.publish.timeout` (30 s), which is removed
  after `cluster.follower_lag.timeout` (90 s), can do so. Since the open runs off the applier thread, there is one more
  case: an open that found no Aspen index and began creating it just before the node applied the deletion (the
  abandon comes too late for a create in flight), when the cleaner probes before that create registers.
- **A restore setting `index.auto_expand_replicas`** on an Aspen snapshot's index (through `index_settings`) gives a
  red index rather than a refusal: the settings check first runs when each shard is created and fails it. A restore
  changing `index.number_of_replicas` is accepted. With the cluster state in Aspen the first is refused.
- **A hung open holds a recovery slot.** While Aspen is slow or unreachable, an Aspen shard's recovery waits for its
  open (up to the 30 s connection wait, then the open's outer bound) instead of failing within 10 s as before.
  Recoveries in progress count toward the node's `cluster.routing.allocation.node_initial_primaries_recoveries` (4)
  and `node_concurrent_recoveries`, so on that node new primaries of other indices, Aspen or not, wait behind them
  (throttled, not failed) until the opens complete or fail. A shard closed meanwhile frees its slot at once (its open
  is abandoned). Possible remedies, and what they cost in allocation retries, are `Backlog.txt` item 2.

### Shrink (implemented)

`_shrink` of an Aspen index, so ILM's `shrink` too, gives an Aspen index holding every acknowledged document. Spec:
`docs/superpowers/specs/2026-12-25-shrink-design.md`. Split and clone stay refused (`Backlog.txt` item 12).

- **A byte copy.** Elasticsearch recovers the target from the source shards' last commits (`addIndexes`), which copies
  the segment files as they are: `AspenShardDirectory` is a `NoHardLinksDirectory`, so nothing tries to hard-link them.
  The data is read from and written to Aspen once, and takes twice its space until the source is deleted. The target
  then shares nothing with its source. Sharing chunks between the two would save the copy, but every free in
  lucene-aspen would have to count references, and ILM's `forcemerge` after a shrink rewrites most of the data anyway.
- **What is refused** (`AspenStoreSettings.checkResize`, on a target's settings, told by `index.resize.source.uuid`).
  Setting providers do not run on a resize, so a target inherits its source's Aspen settings: one with some of
  `index.aspen.enabled`, the `aspen` store type and the `aspen` allocator but not all three was asked to cross between
  Aspen and local storage. A request overriding all three by hand is not detected. A separated target needs a replica.
  A shrink that itself separates the index (`index.aspen.primary_searchable: false` in the request) should also set
  `index.write.wait_for_active_shards: 0`, as a restore that does so should: no provider adds it, and Elasticsearch's
  default of 1 stops writes whenever no replica is active. It is not refused, as the target of an index separated by a
  restore without it looks the same, and ILM must be able to shrink that.
- **A source copy that is a search replica.** Elasticsearch shrinks on any node holding a started copy of every source
  shard, and copies from those copies' last commits, flushing them first. A replica cannot flush, and the newest commit
  misses what only the primary's translog holds, so the shrink would silently lose it. So
  `AspenSearchEngine.acquireLastIndexCommit(flushFirst = true)` has the primary flush (`TransportAspenFlushAction`,
  which answers the generation of the primary's last commit), then waits until this copy sees that commit and its shown
  point covers it, for at most 2 minutes. While the shard has no started primary (a failover, a move) it asks again
  within that time. If anything else fails, or the time runs out, it throws, never returning an older commit: the
  target's recovery fails and Elasticsearch retries it at once, `index.allocation.max_retries` (5) times, after which
  the target stays red until `_cluster/reroute?retry_failed`. The disk usage API asks the same of replicas.
- **Separated indices.** ILM gathers a source's copies on a node without asking `AspenCopiesDecider`, so perhaps its
  replicas on a `search` node. The target's primary may start there, as a shrink's must start where the source copies
  are, and then moves, copy-free, to a node that takes primaries. Its replica is refused that node until it has gone:
  Elasticsearch's desired balance is a set of nodes for each shard, not saying which copy is for which node, and is
  computed on a simulation in which the primary has already moved. With one search node, it would name that node for the
  replica, find the primary on a desired node, and never move it. Without a node that takes primaries, it stays.
- **As for any index.** A shrink through the API gives the target 1 replica unless the request names a count (ILM
  passes the source's). A write in flight when the write block is applied is treated as Elasticsearch treats it.
- **A file merged away during the copy** fails the recovery, which is retried: only the primary's deletion policy keeps
  the files a replica reads.
- **During a rolling upgrade** from a plugin without shrink, a node still running it refuses the target's shards, and a
  primary on one cannot be asked to flush. Shrink once every node is upgraded; a target that spent its retries starts
  after `_cluster/reroute?retry_failed`.

## Caches and warming (implemented, stage 4)

Ported from lucene-aspen-opensearch (its docs/Design.md, "Caches and warming"). Every Aspen shard reads in
lucene-aspen's remote mode, through a block cache with an optional disk tier, and every copy warms the segments a
refresh adds before searches see them. The decisions are in `docs/superpowers/specs/2026-12-20-caches-and-warming-design.md`.

- **Settings (implemented).** Static node settings, in `AspenNodeSettings`:
  - `aspen.cache.memory_size` (default `256mb`, `BlockCache.DefaultMaxBytes`; must be positive): the cache's
    off-heap memory;
  - `aspen.cache.disk_size` (default `0b`: no disk tier): the bound of the disk tier;
  - `aspen.prewarm.max_bytes` (default `64mb`) and `aspen.prewarm.timeout` (default `5s`): lucene-aspen's
    `PrewarmOptions` limits per warm, on primaries and replicas; either at zero disables warming. The warmed
    extensions stay lucene-aspen's.
- **One cache per node (implemented).** With neither cache setting set, shards use lucene-aspen's JVM-wide
  `BlockCache.shared`, as before (several nodes in one JVM, as test clusters run, share it). With either set,
  `AspenNodeCache.build` gives the node its own `BlockCache`, built once in `startAspen` (`createComponents`) on a node
  with `aspen.client.config`, before the connection starts: not per connection attempt, as a retry would find the disk
  tier's lock held by the failed attempt's cache. Every `AspenNode` the connection builds carries it and the warming
  limits into every shard directory's `DirectoryOptions` (`AspenPlugin.nodeDirectoryOptions`). On a node without
  `aspen.client.config` the cache and warming settings do nothing, and one warning names those set. The plugin's
  `close` closes the node's own cache after the connection, best-effort; nothing depends on it (a dead process's disk
  tier lock is dropped by the OS, and the tier's next open rescans its folder).
- **The disk tier (implemented).** Under `<first data path>/aspen-cache` (Elasticsearch's data path has no `nodes/0`
  level), one per node, and only on nodes with a data role (`DiscoveryNode.canContainData`): others read no blocks,
  so on them `aspen.cache.disk_size` is logged at info as ignored. The plugin's entitlement policy grants read-write
  access to that folder alone (see "Packaging"). Elasticsearch leaves the folder alone: `NodeEnvironment` reads only
  `indices` and the node's metadata state, and `elasticsearch-node repurpose` removes only those, so a node
  repurposed away from a data role keeps the folder until an operator removes it. The folder is a cache: removing it
  while the node is down is always safe.
- **Start-up checks (implemented).** `aspen.cache.memory_size` larger than the JVM's direct memory limit fails node
  startup, naming the setting: the off-heap cache counts against it, Netty shares it, and Elasticsearch's launcher
  sets it to half the heap unless the operator does. Over half of it is logged at warn. The limit is the JVM's
  `MaxDirectMemorySize` option, read through the JDK's `HotSpotDiagnosticMXBean` as Elasticsearch's `JvmInfo` reads
  it (`JvmInfo.Mem` has no getter for it); unset or unreadable, it counts as unknown and the check is skipped, logged
  at debug. Setting only `aspen.cache.disk_size` gives the node its own cache of the default memory size, and the
  check's messages say so, as the operator did not choose it. A disk tier that cannot be opened (`DiskCacheInUse`, an
  I/O failure) fails startup too, naming `aspen.cache.disk_size` and the path. A node that builds its own cache logs
  it at info: its memory size, its disk tier, and the direct memory limit it was checked against ("unknown" when the
  check was skipped).
- **Operational requirements.** Direct memory covers `aspen.cache.memory_size` besides Netty's buffers; data nodes
  with `aspen.cache.disk_size` set need that much disk free under their first data path.
- **Warming on replicas (implemented, stage 3).** `AspenSearchEngine` reads through lucene-aspen's
  `AspenNrtReaderManager`, which warms every reader it opens, the first one whole, within the directory's `prewarm`
  limits: the node's, since this stage.
- **Warming on primaries (implemented).** `AspenPrimaryEngine` adds a refresh listener on its INTERNAL reference
  manager, after the publishing listener, so a refresh is published to replicas before it warms. It warms only within
  refreshes of the EXTERNAL manager (searches' readers), marked by a thread-local set by a listener on that manager:
  `InternalEngine`'s external manager refreshes the internal one on the same thread, then swaps its reader in, so the
  warm completes before searches see the reader. `getReferenceManager` is `protected final`, so this needs no fork
  change; `InternalEngine`'s own external warmer listener, which does receive the previous reader, is private.
  Internal-only refreshes (flushes, realtime gets, version-map lookups) do not warm: no search sees their reader, and
  the next external refresh warms what they brought, as it compares with the last reader warmed, not the previous
  internal one. Each warm calls `Prewarm.warm` on the unwrapped readers (`FilterDirectoryReader.unwrap`:
  Elasticsearch's soft-deletes and `ElasticsearchDirectoryReader` wrappers hide the `SegmentReader`s `Prewarm`
  recognises). The engine keeps a reference to the last reader warmed until a newer one replaces it or the engine
  closes or fails; the previous reader a warm compares with needs no reference of its own: it is the external
  manager's current reader, which the external refresh running the warm holds until it returns, even if the engine
  fails meanwhile.
- **The first warm (implemented).** The first warm after a primary engine opens (a restart, a promotion, a
  relocation target's new engine) warms the whole index, in the background (`aspen-first-warm` daemon threads),
  holding its own reference to the reader: a promotion's engine swap refreshes inside its pause, and must not wait for
  a whole-index warm. Searches may meet cold segments until it finishes: on a promoted replica most blocks are already
  in the node's cache, from serving as a replica; a relocation target's node has usually never read the index, so
  its cache starts cold.
- **The hand-off's source (implemented).** A relocating primary first pre-flushes with nothing blocked
  (`prepareForRelocation`), and that refresh warms as any refresh does, outside the pause. Readying the hand-off
  itself (`prepareForHandoff`, and `prepareForEngineReset` again just before the swap) it flushes and refreshes with
  operations blocked, and those refreshes do not warm: the source is about to give up its writer, and a warm would
  only lengthen the write pause.
  If the hand-off is aborted, searches' next refresh warms what they brought. The swap itself does warm: the source's
  new `AspenSearchEngine` opens an `AspenNrtReaderManager`, whose constructor warms its first reader whole, inside the
  pause (stage 3's behaviour, now within the node's limits). Its blocks are mostly in the node's cache already, since
  the primary has just served and warmed them, so this costs little; `Backlog.txt` item 3 holds a lucene-aspen option
  to open a reader manager without that warm. Refreshes while translog recovery is
  pending do not warm. With warming disabled no listener is registered. `Prewarm` logs its own failures; one that
  reaches the listener from a warm run in the refresh (`AlreadyClosedException` from a closing directory) releases the
  reader and fails the refresh, one from the background warm is logged at debug, and an interrupted warm keeps the
  thread's interrupt and leaves the new segments cold.
- **Cost.** A refresh of searches' readers that brings new segments waits for their warm, up to
  `aspen.prewarm.timeout`; its new segments are small, so a warm normally costs a few Aspen round trips, and the full
  timeout is reached only when Aspen itself is slow. Flushes, realtime gets, recoveries and a hand-off's refreshes
  never wait for a warm.

## Hot and warm tiers (implemented, stage 5)

Ported from lucene-aspen-opensearch; the decisions are in `docs/superpowers/specs/2026-12-20-hot-and-warm-tiers-design.md`.
A hot node keeps a local mirror of the shards it hosts, a warm node reads from Aspen through the block cache. **The
settings, the mirror's folder, leftovers, local size, serve-first off (the wait of new hot copies) and the tests are
implemented**, with no fork change. lucene-aspen gained one general option for it, `MirrorOptions.usableSpace` (its
commit `9f1ada2`: where usable space is read; "Packaging" says why), which the spec did not expect. An index is placed
on a tier by Elasticsearch's own allocation, as below.

- `aspen.node.tier` (`hot` or `warm`; any other value fails node startup). Unset, the tier comes from the node's roles
  (`DiscoveryNode.getRolesFromSettings`): hot when they include `data_hot` and none of `data`, `data_warm`,
  `data_cold`, `data_frozen` (`data_content` does not count), warm otherwise. A node with the default roles carries
  `data`, a member of every tier, so it is warm.
- `aspen.mirror.serve_first` (default `true`): whether a hot copy serves before its mirror is complete. Serve-first off
  is a preference with a bounded wait, not a guarantee (below).
- `aspen.mirror.wait_timeout` (default `20m`): the longest a new replica or relocation target waits for its local copy
  with serve-first off, capped at one minute under `indices.recovery.recovery_activity_timeout`
  (`AspenNodeSettings.effectiveWait`).

All three are node-scoped and not dynamic. On a node without an Aspen client, setting any of them (a derived tier is not
set) logs the same "ignored" warning as the cache settings. A hot node logs its tier at info at startup, naming where it
came from (`aspen.node.tier` or the node's roles).

**Mirrored shards (implemented).**

- **The folder.** On a hot node, an open index's shard opens its `AspenDirectory` with lucene-aspen's `MirrorOptions`
  on `<shard data path>/aspen-mirror` (`AspenMirrors.mirrorOptions`, carried by `AspenNode.mirror`), beside the shard's
  `_state`: `waitOnOpen = false` whatever the node's options (the open never waits for a download),
  `showBeforeLocal` from `aspen.mirror.serve_first`, and a free-space floor read at each check, the high disk
  watermark's free bytes on the mirror's file system (`DiskThresholdSettings.getFreeBytesThresholdHighStage`, its
  `max_headroom` included, tracking the cluster setting's updates; no floor with
  `cluster.routing.allocation.disk.threshold_enabled: false`). Remote reads still go through the node's block cache.
  Being under the shard folder, the mirror is Elasticsearch's to clean up: `IndicesStore` deletes a no-longer-assigned
  copy's shard folder once the shard is active elsewhere (`NodeEnvironment.deleteShardDirectoryUnderLock`, its
  custom-data-path location too), and index deletion removes the index's folders on every node. A shard that comes back
  to a node whose folder is still there reuses its complete files. The tier is read once (node startup), the index's
  state when the shard is created (closing or opening an index recreates its shards).
- **Off the applier thread.** `newDirectory` decides only whether the shard mirrors (the node's tier, whether its path
  is a custom `index.data_path`, whether the copy is searchable), registers a mirrored open with `AspenMirrors.opening`
  before the open starts, and returns its `AspenPendingDirectory` at once; the mirror's options, and the leftover move
  below, are applied inside the open, on the factory's own threads.
- **Closed indices keep their mirror (a departure from lucene-aspen-opensearch).** On a hot node a closed index's
  shards (`NoOpEngine`) open mirrored too. A closed index's commit does not change, so a complete mirror downloads
  nothing, its bytes stay counted on the node's disk, and reopening the index (which Elasticsearch requires to change
  a static index setting, such as analysis) shows its mirror at once, with nothing to download again. lucene-aspen-
  opensearch opened closed shards remote and moved their mirror out, so every close and reopen downloaded each hot copy
  in full. The cost: a closed index allocated to a hot node where it has no mirror (a relocation while closed)
  downloads it, as an open index's shard would.
- **Warm nodes and leftovers.** Shards on a warm node, shards with a custom `index.data_path` (below), and a separated
  index's primaries, which serve no searches, open remote. Such a shard moves a leftover `aspen-mirror` (a node switched
  from hot to warm) out of its shard folder with one atomic rename into `<root data path>/aspen-mirror-trash/<index
  UUID>-<shard>-<random>` (`ShardPath.getRootDataPath`: the node data path, or the custom `index.data_path` root, so the
  rename never crosses file systems), never while a mirror in that folder is open, or opening, in this JVM
  (`AspenMirrors.inUse`: an earlier copy's late close, a new copy's open). The check and the rename run under the
  folder's entry in `AspenMirrors`' registry, which a mirrored open's registration also takes, so no mirror starts
  opening in a folder between the check and the rename. One daemon thread (`aspen-mirror-delete`) empties the trash: at
  node start for every node data path, and at each shard's open for its root data path. A failed move or delete is
  logged at debug and retried at the next open, or left for Elasticsearch's removal of the shard folder. The move runs
  in the shard's open, possibly after the shard closed and released its `ShardLock`, so an open no longer wanted (the
  shard closed or abandoned meanwhile) moves nothing.
- **Known limitation.** A hot shard reopened on the same node while an earlier open of its folder is still pending
  (bounded by the open timeout) fails with lucene-aspen's `MirrorInUse`, and Elasticsearch's allocation retries try
  again.
- **Local size.** `AspenShardDirectory.estimateSizeInBytes` is the opened `AspenDirectory`'s `localBytes` (a running
  total, downloads in flight included), found through any wrappers; 0 for a remote shard, while the open is pending or
  after it failed (stats never wait on Aspen), and for any other directory; it never throws. Elasticsearch reads it for
  store stats and `ClusterInfo`'s shard sizes, so `DiskThresholdDecider` sees a hot node's real use, with no fork change.
  The data-set size stays the index's size.
- **Known limitation: a warm-to-hot move is under-charged.** A shard moving from a warm node to a hot one is charged
  its source copy's local size, 0, so `DiskThresholdDecider` admits it without counting its download; the floor keeps
  the node safe, and the decider sees the real size once it is local. Checked against the fork whether the gap can
  close without a fork change: it cannot. `DiskThresholdDecider` sizes a moving or initializing shard with
  `ExpectedShardSizeEstimator.getExpectedShardSize`, which for a peer recovery (and a relocation) asks `ClusterInfo`
  for `getShardSize(shardId, primary)`, the copy's `shardSizes` entry, and only falls back to the primary's size when
  the replica has none (a 0 is an entry). `InternalClusterInfoService` fills `shardSizes` from the store stats'
  `sizeInBytes` (the local size, so 0 on a warm node), and the data-set size it also collects (`shardDataSetSizes`) is
  read by neither the estimator nor the decider. The plugin has no hook between the two: the only ways are to report
  the data-set size as the local size (which would make a warm node count bytes it does not hold) or a fork change to
  the estimator, so the gap stands, documented, as on OpenSearch.

**Serve-first off (implemented).** With `aspen.mirror.serve_first: false` a hot node opens its mirrors with
`showBeforeLocal = false`, and every peer recovery target of an open Aspen index there (a new replica, or a relocation
target, replica or primary) waits for its local copy before it serves (`AspenServeFirstWait`); never a primary's own
store recovery, a restore, or a lost primary placed again (Elasticsearch never promotes a search replica: a lost
primary is a store recovery).

- **Where the wait sits: in the plugin's two recovery actions**, not in an `IndexEventListener` as on OpenSearch. Every
  Aspen peer recovery already runs through one of them, as Aspen copies are never recovered by file copy, and neither
  path goes through Elasticsearch's own `preRecovery` call in `PeerRecoveryTargetService` (the plugin runs the shard's
  pre-recovery listeners itself). `TransportAspenReplicaRecoveryAction` (every search replica) waits before it runs the
  pre-recovery listeners and opens the engine; it contacts no source. `TransportAspenPrimaryRelocationAction` waits on
  the target, in `doExecute`, before it sends its start request to the source: not later, as the target runs its
  pre-recovery listeners only after the source has swapped its engine to a search engine that refuses writes, so a
  wait there would block the index's writes for its whole length. Waiting first, the source keeps its writer and takes
  writes throughout, and the relocation hands off only once the target's copy is local. No fork change.
- **Its threads.** The wait first awaits the shard's pending directory open without blocking
  (`AspenPendingDirectory.openedOrAbandoned`: a shard closed while its open is pending abandons it, which ends the wait
  at once rather than at the open's bound, so a closed target does not keep its recovery slots), then polls
  `AspenDirectory.waitUntilLocal` in steps on the generic pool: each step holds a generic thread for up to one second
  (`PollStep`), and the thread is free between steps, which the thread pool's scheduler reschedules. It completes the
  action's listener once the copy is local, the floor holds the download back (`waitUntilLocal` returns before its
  step: timed, as lucene-aspen's public API does not expose `LocalMirror.heldByFloor`), the wait is overdue, the shard
  closed or its recovery cancelled (`isRecoveryCancellationRequested`). A cancelled or closed shard ends the wait
  within a step; the action's own `ensureRecoveryNotCancelled` then fails the recovery, which releases the store. The
  wait never fails the listener itself (only a rejection by a closing node does: each step is an `AbstractRunnable`).
  Each step first nudges the mirror with a `listAll`, which refreshes it and so retries a failed download once its
  back-off has passed (lucene-aspen's "Refresh"): a one-second step ends before `waitUntilLocal`'s own nudge.
- **Its length** is `AspenNodeSettings.effectiveWait`: `aspen.mirror.wait_timeout`, at most one minute under
  `indices.recovery.recovery_activity_timeout` (read from the cluster settings at each wait, as it is dynamic), at
  least 0, counted from the action's start (the directory's open included). A waiting recovery holds its node's
  incoming recovery slot (and, for a relocation, the source's outgoing one) meanwhile.
- **At the limit, or under the floor,** the copy serves anyway with one warning naming the shard, about how many bytes
  are still remote (the directory's file lengths less `localBytes`) and why; never a failed recovery.
- **Promotion and lost primaries.** A primary placed on a hot node after its node was lost recovers from its store and
  never waits; taking `write.lock` makes the mirror show the newest commit, local or not, so its engine starts from
  the newest commit's sequence numbers whatever its mirror held.
- **Known limitation: refreshes wait for downloads.** With serve-first off a hot replica shows a new point only once
  its files are local, unless the free-space floor holds them back (then it shows it at once, read remotely). So a
  write with `refresh=wait_for` waits until every hot replica has downloaded the refresh's new files, and a search on
  a hot replica that waits for a refresh (a search-idle replica's next search) waits for them too; searches that do
  not wait for a refresh see the replica's previous point meanwhile. New segments are normally small, but a slow or
  failing download delays these writes and searches for as long as it lasts (a test holding the downloads saw a
  `wait_for` bulk hang until it was abandoned).

### Serve-first off is a preference, not a guarantee

Operators may read `aspen.mirror.serve_first: false` as "a hot copy never serves until it is fully local". It does not
mean that, for three reasons (as on OpenSearch):

- **A bounded wait.** A new hot copy (a new replica or a relocation target) waits at most `aspen.mirror.wait_timeout`
  (20 minutes by default) for its local copy, capped at one minute under `indices.recovery.recovery_activity_timeout`,
  as Elasticsearch fails a recovery idle that long (30 minutes by default). Without a bound, a shard larger than the
  node's free space, a download held back by the disk floor, or a slow Aspen system would leave a relocation or a new
  replica stuck for good, with nothing to show the operator but a recovery that never ends. 20 minutes covers about
  120 GB at 100 MB/s; the setting raises it up to the cap, and raising `indices.recovery.recovery_activity_timeout`
  raises the cap.
- **Serve, not fail, at the limit.** Past the wait, or while the disk floor holds the download back, the copy serves
  anyway, reading what is not local from Aspen as every warm copy does, and logs a warning naming the shard and how
  much is still remote. Later, while the floor holds its downloads back, a serving hot replica shows each refresh at
  once, read remotely, rather than staying on an old point. Failing the recovery instead would make Elasticsearch
  retry the allocation up to `index.allocation.max_retries` times, each retry on a hot node meeting the same download
  and the same disk, then leave the shard unassigned until `_cluster/reroute?retry_failed`: a stuck relocation stays
  on its source (harmless), but a new replica leaves the index yellow, with less search capacity. Remote reads are
  always correct, so serving is the safer failure.
- **Never on a primary's recovery.** A primary recovering after a restart and a lost primary placed on another node
  never wait, whatever the setting: until they finish the shard takes no writes and, without started replicas, serves
  nothing, so a wait of up to 20 minutes would turn a failover of seconds into an outage. Only new replicas and
  relocation targets wait, as the existing copy keeps serving meanwhile; only the moment the new copy takes over is
  delayed.

### Moving between tiers, and ILM

A node's tier is its own; an index moves between tiers by Elasticsearch's allocation, and every such move is stage 3's
copy-free relocation: `index.routing.allocation.include._tier_preference` (the setting is in the server; its
enforcement, `DataTierAllocationDecider`, is x-pack, so it is not in the in-process tests, which move indices with
allocation filters, `include._name` and `require._name`; `check-plugin-aspen.sh` moves by `_tier_preference`, and by
`require._name` too, as a node with the `data` role matches every tier), ILM's `migrate`, allocation filters, a reroute. Warm to hot:
the target serves at once and its mirror fills, one full download per hot copy. Hot to warm: the source's shard folder,
mirror included, is deleted once the shard is active on the target. A moved-away shard whose download is still running
stops writing at its close, and Elasticsearch then removes the folder.

- `migrate` (implicit in every phase after hot) rewrites `_tier_preference`, so it moves the index as above; ILM
  itself is x-pack and not run by any test here. Its actions that act on the index through Elasticsearch's own APIs
  (`forcemerge`, `readonly`, `rollover`, `delete`) are not affected by the store.
- ILM's `shrink` moves a copy of every shard to one node, copy-free, then shrinks there (see "Shrink").
- **An ILM step that stalls on Aspen indices.** `searchable_snapshot` (x-pack) mounts a snapshot as a new index that is
  not an Aspen index, so a policy using it stalls at that step. It is documented, not refused: leave it out of the
  policies of Aspen indices. Cold and frozen nodes are warm for Aspen shards (nothing but hot mirrors).

### Operational requirements

- A hot node needs local disk for the full size of every Aspen shard it hosts (the mirror holds a whole copy), below
  the high disk watermark: the mirror stops downloading at that watermark's free-space floor (best effort), the
  shard then serves what is not local from Aspen, and Elasticsearch's own watermarks, now seeing the mirror's bytes,
  are the backstop.
- Give hot nodes the role `data_hot` without `data` (and without `data_warm`, `data_cold`, `data_frozen`); `data_content`
  may stay. A node with the default roles carries `data` and is warm; `aspen.node.tier: hot` makes it hot anyway.
- The mirror needs Linux (lucene-aspen's mirror mode) and one mirror directory per shard folder per JVM.
- A shard with a custom `index.data_path` never mirrors, even on a hot node: it opens remote, as on a warm node. Its
  mirror folder would be under `path.shared_data`, which the plugin's entitlements (relative to the node's data path,
  see "Packaging") do not cover, so the mirror's first write would fail and the shard never start. Its leftover move is
  attempted as for any remote shard, and is best effort: a denied one is logged at debug and the shard opens anyway.
  `AspenDirectoryFactorySuite` checks such a shard opens with no mirror; no real-system check covers it.

### Tests (stage 5)

- `AspenHotTierSuite` (the in-process cluster, two hot nodes, one by role and one by `aspen.node.tier` over warm roles,
  and one warm): a hot shard mirrors under its shard folder and a warm one does not; warm to hot hands off without
  waiting and its reads end local; hot to warm and index deletion remove the mirror folder, a move mid-download
  included; a restarted hot node reuses its files; closing and reopening an index on a hot node keeps its mirror,
  downloading nothing; a node restarted from hot to warm deletes its leftover mirror; the cluster info records a
  mirrored shard's local size; serve-first off: a relocation hands off only once the copy is local, a primary
  relocation's wait happens before the source swaps, a cancelled relocation ends its wait, the copy serves at the limit
  with a warning, the wait follows a dynamic update of `indices.recovery.recovery_activity_timeout`, a lost primary's
  placement is never delayed, a primary placed while the newest commit's download is held keeps every acknowledged
  write, and a hot replica whose downloads the floor holds keeps showing new writes.
- `AspenNodeSettingsSuite`: the tier from the node's roles (`data_hot`, `data_hot` with `data_content`: hot; default
  roles, `data_warm`, `data_content`: warm), the setting overriding both ways, an invalid value refused, the mirror
  settings' defaults, `effectiveWait`, and the settings reported on a node without a client.
- `AspenMirrorsSuite` (the folder, the floor from each watermark form and its dynamic update, leftovers moved to the
  trash and never while a mirror is open or opening, the sweep, a custom data path), `AspenServeFirstWaitSuite` (which
  recoveries wait, the warning, the pool's thread free between steps, an abandoned open ending the wait, a rejected
  step) and `AspenDirectoryFactorySuite` (a hot shard's open returns while its download is held, a closed index's shard
  keeps its mirror and a reopened one reuses it, custom data paths and warm nodes open remote, `estimateSizeInBytes`
  through the store's wrappers and 0 while the open is pending).
- `scripts/check-plugin-aspen.sh`: the hot node's mirror holds every file of the shard whole, within 30 s, with
  entitlements enforced; the moves by `_tier_preference` and back; the restart as warm deleting the leftover. It is
  where the two entitlements in "Packaging" (below) were observed. ILM itself is x-pack and is in neither test.

## Separated indexing and search (implemented)

By default an Aspen primary indexes and searches, so both share its node, heap and block cache. An index can opt out:
with `index.aspen.primary_searchable: false` it is *separated*, its primary only indexing (`INDEX_ONLY`) and its
replicas only searching (`SEARCH_ONLY`), on nodes an operator can designate for each. Heavy queries then never slow
indexing, and each side scales and fails on its own. Spec:
`docs/superpowers/specs/2026-12-25-separated-indexing-and-search-design.md`. Nothing changes for any other index.

- **The index setting.** `index.aspen.primary_searchable`: boolean, default `true`, index scope, final. `false` needs
  `index.aspen.enabled` and at least 1 replica, as no search reaches the primary: 0 is refused at creation (by the
  setting provider, which alone sees what the request and templates say: Elasticsearch validates a component or legacy
  template on a temporary index with 0 replicas if it names none), on updates of open and closed indices, and on a
  restore, before it creates anything. When neither the request nor a template
  gives them, the provider sets `index.number_of_replicas: 1` and `index.write.wait_for_active_shards: 0`. The second,
  because Elasticsearch counts only searchable copies there: its default of 1 would stop writes whenever no replica is
  active, which is what the separation is meant to prevent. A write still waits for its primary.
- **Roles.** `AspenRoleStrategy` makes copy 0 `INDEX_ONLY`. Elasticsearch's own routing then sends searches, gets and
  term vectors to searchable copies only; realtime ones go through the primary first, as for any search replica. With
  no started replica, searches fail; they never fall back to the primary.
- **Which nodes take which copies.** `aspen.node.copies` (node scope, not dynamic): `all` (default), `index` or
  `search`; any other value fails startup. The master decides placement, so each node publishes its value as the node
  attribute `aspen_copies` (`Plugin.additionalSettings`), only when it is not `all`; setting `node.attr.aspen_copies` by
  hand fails startup. `AspenCopiesDecider` refuses a separated index's primary on a `search` node and its replica on an
  `index` node, for both allocating and remaining. It is strict: a copy with no node to take it stays unassigned, and
  allocation explain says why, and a node replacement (a `REPLACE` shutdown) does not override it. A node restarted with
  another value is given only the copies it now takes. The one exception is a shrink's new primary, which may start on a
  `search` node but not stay (see "Shrink"). It holds on a node without `aspen.client.config` too. Every other
  index ignores the setting, so data tiers or allocation filters must keep them off these nodes if that is wanted; tiers
  also still apply to separated indices.
- **What the primary leaves out.** Its directory opens without warming and, even on a hot node, without a mirror
  (`AspenDirectoryFactory`, from the shard's routing): both only make searches fast. Serve-first waits do not apply to
  it, and a leftover mirror is removed as on a warm node. Elasticsearch's own warmers skip it (fork change 16). Its
  merges and id lookups still read through the block cache, which ingest nodes can keep small
  (`aspen.cache.memory_size`). Its engine is the same `AspenPrimaryEngine`, publishing and announcing each refresh.
- **`refresh=wait_for`.** For an unsearchable primary Elasticsearch waits, after the refresh, for a flush
  (`Engine.addFlushListener`), as in stateless mode only a commit reaches search copies. Here a refresh publishes, so
  `AspenPrimaryEngine` completes that listener at once; the replicas are then asked to refresh and show the write. So
  does the `AspenSearchEngine` a hand-off leaves on the old primary, which such a write may just meet.
- **Failures.** Losing a search node stops searches on its shards until another takes them, never writes. Losing an
  ingest node is a primary failover as for any Aspen index: no acknowledged write is lost, and searches on its shards
  fail until it ends ("Failures with replicas").
- **Converting an index.** The setting is fixed at creation, but a restore may change it either way, as a restored
  index's roles are made afresh. Providers do not run on a restore, so one that separates an index must also set
  `index.number_of_replicas` to at least 1 if the snapshot has 0 (else it is refused), and should set
  `index.write.wait_for_active_shards: 0`.

The limits are listed under "Key trade-offs".

## Cluster state in Aspen (implemented)

An opt-in mode that keeps the cluster state in Aspen too, so a cluster that lost every Elasticsearch node comes back
by itself. Spec: `docs/superpowers/specs/2026-12-26-cluster-state-in-aspen-design.md`. In the mode every index is an
Aspen index, system indices included (see "Every index in Aspen"). Losing every node is tested on the in-memory Aspen
system (`AspenClusterRecoverySuite`) and on a real one (`scripts/check-plugin-cluster-state.sh`). For operators:
"Recovering a lost cluster" and "What the mode costs", below.

- **Settings (implemented, `AspenNodeSettings`).** `aspen.cluster_state.enabled` (false), chosen when a cluster is
  created and the same on every node, whatever its roles; `aspen.cluster_state.heartbeat_frequency` (15 s, at least 1 s)
  and `aspen.cluster_state.max_missed_heartbeats` (2). A cluster is found by its `cluster.name`, so clusters sharing an
  Aspen system need different ones, and the name is never changed: a node given another one on its old data path does
  not start (see "Guards"). `cluster.initial_master_nodes` is not needed, and has no effect. A cluster
  that loses its master, in a crash or a clean stop, has none for up to frequency times misses, then holds an election;
  one more frequency if no master-eligible node that is left has a state (see "Elections without a state").
- **Wiring (implemented, `AspenCoordination`).** `AspenPlugin` is a `ClusterCoordinationPlugin`, and in the mode gives
  Elasticsearch's coordinator the parts below, with its own `StoreHeartbeatService` and `SingleNodeReconfigurator`. They
  share one term record, opened or created when the first election asks for it, over the node's one connection: an
  attempt under way is shared, a success kept, and a failure tried again by the next call. So nodes start while Aspen is
  unreachable and elect a master once it answers. Without the mode only the validator of joins is there.
- **Guards (implemented, `AspenClusterStateGuards`).** Each names the setting at fault and what to do, and changes
  nothing.
  - In the mode a node does not start without `aspen.client.config` and both allocators, with the role `voting_only`
    (the election strategy replaces the one that keeps such nodes from being elected), or with
    `cluster.system_indices.auto_expand_replicas` set (it would override what Aspen indices need).
  - A data path belongs to one kind of cluster, as the other kind of node would start a new, empty one. In the mode, a
    node whose data path holds a cluster state does not start. A node in the mode marks its data paths before it takes
    part in a cluster (`_state/aspen-cluster-state-<n>.st`, beside the node metadata file and written by the same
    Elasticsearch code, so it needs no entitlement), and does not start without the mode.
  - The mark has the cluster's name. A node whose data path is marked with another name than `cluster.name` does not
    start, as it would find no state under the new name and start a new, empty cluster. Setting the name back goes on
    with the old cluster. An empty data path joins, recovers or starts the one of the new name; the old state stays in
    Aspen under the old name. The mark is written unless every data path has it, so a path added later gets one too.
    New machines have no mark, so recovery on empty disks is not affected.
  - Joins: the mode is published as the node attribute `aspen_cluster_state`, which may not be set by hand, and a join
    is refused unless the node and the master agree. Both check it, so one of them having the plugin is enough.
    Elasticsearch validates no join until the new master has a state to publish, so a node without the mode whose join
    arrives just then is in the first states published. It refuses them itself, which is why the validator is there
    without the mode too, and the master drops it after `cluster.follower_lag.timeout` (90 s). A node without this
    plugin would not refuse.
  - Elections: a node in the mode that is given the `cluster.name` and seed hosts of a cluster without it is refused
    there, and elects itself, as its own vote is enough. Elasticsearch's candidates ask every node they found to join,
    which makes a master stand down before any join is checked. So a candidate in the mode asks only nodes that are in
    the mode too (`shouldSendStartJoinRequest`, by the same rule as joins), and logs a warning, once per node, for each
    one it leaves out. The other cluster keeps its master and its term.
  - What remains of such a wrong setup: terms can still cross, which can cost either cluster an extra election. It takes
    an election or a restart under way: a node without a master that finds the other cluster's master takes over its
    term, and brings it to its own master when it joins that; a master that has not published a state yet takes the term
    of a foreign node that asks to join; and candidates without the mode still ask nodes in it. Such an election can
    also put a node in the mode into the first state of a cluster without it, for a moment. A small cluster may then
    keep it as a voter after it has gone, and so need more of its other nodes for a quorum. To remove it there, find its
    node ID: `metadata.cluster_coordination.last_committed_config` in `GET _cluster/state/metadata` lists the voters'
    IDs, and `GET _cat/nodes?full_id=true&h=id,name` those of the nodes present. Then `POST
    _cluster/voting_config_exclusions?node_ids=<id>` retires it, and `DELETE _cluster/voting_config_exclusions` clears
    the exclusion afterwards. By name it does not work: the request succeeds, but Elasticsearch cannot tell the ID of a
    node that has gone, and the voter stays. No data is lost in any of these. Another
    `cluster.name`, or seed hosts of which none, on either side, is the other cluster's, ends all of it. So the refusal
    of a data path with a cluster state asks for one of them besides an empty data path.
- **The term record (implemented, `AspenTermRecord`).** One Aspen key-value object per cluster that elects the master.
  It holds the highest term granted, the node it was granted to and the last heartbeat, in this plugin's own format
  (a format byte, then the fields). It is registered as `elasticsearch-cluster/<cluster name>` in the registry namespace
  `lucene-aspen-elasticsearch`; the state index has the same name in lucene-aspen's.
- **A term is granted once, to one claim.** Nodes will forget their votes, so safety rests on this. Every write requires
  the object revision it read: of the writes based on one revision at most one commits, so terms only rise, and a
  claim and a heartbeat cannot overwrite each other. A heartbeat at another term is refused (`TermSuperseded`).
- **A claim of unknown outcome** is settled by reading the record again. The owner recorded proves nothing, as the same
  node may have claimed twice; the revision of the term's key does, being the id of the transaction that wrote it. If it
  is not this claim's, the claim is tried again, which is safe even if the first attempt is still under way: both
  require the same revision, so only one can commit. A claim not settled within `ioTimeout` fails, and at worst its term
  is granted to nobody.
- **Creation.** The state index first, then the record, each only once the registry has proved it absent; a timeout or
  any other failure starts no create. (One already under way at the deadline may still commit; the next call finds and
  uses it.) Nodes racing to create end with the same two, and an index left without a record by a crash is completed by
  the next call. A record without its index is damage (`ClusterStateMissing`), never a new cluster. So is an index with
  files but no record (`ClusterStateDamaged`), as only a master writes them, at a term of the record: with a new record
  terms would start again from 1.
- **Elections (implemented, `AspenElectionStrategy`, named `aspen`).** A candidate claims a term and stands at the term
  granted; without a grant there is no election. Its own vote then elects it, whatever voting configuration the state
  carries, and its own acceptance commits a state, as each master makes itself the only voter. Voting exclusions do not
  count. Before a commit the record is read, and the commit fails if the term is another or the read fails: that stops a
  deposed master early, while `write.lock` is what keeps its writes out. A claim is given up after 30 s (Aspen reports
  an unknown outcome after about 22 s), the check after 8 s: a publication that times out meanwhile
  stays the current one until the check ends, and with the 20 s of a state write that is still within the 30 s timeout.
- **Heartbeats (implemented, `AspenHeartbeatStore`).** For Elasticsearch's `StoreHeartbeatService`, which stands down
  after a failed write. So a write is tried again for one heartbeat interval; an attempt is given up after a third of it
  and overlapped by the next. A late one does no harm, as it requires a revision that is gone once a newer heartbeat
  or a claim is written. Each attempt records its own time. A superseded term ends the retries. The service first reads
  the current term, and while that fails it only asks again: an idle master outlasts an Aspen outage, unless another
  node claims a term, and one with a state to write stands down.
- **Elections without a state (implemented, `AspenPreVoteCollector`).** A candidate stands once the last heartbeat has
  expired, by Elasticsearch's `AtomicRegisterPreVoteCollector`. One that has accepted no state since it started
  (version 0) waits one heartbeat interval more, 45 s after the last heartbeat instead of 30 s by default, so that nodes
  which still have the state stand first: if it won, every shard would be allocated afresh (see "What the mode costs").
  It only judges the heartbeat's age differently, so nothing is timed or remembered between pre-vote rounds. In a new
  cluster there is no heartbeat, and nobody waits. It waits whether or not it has discovered other nodes, as it may
  only not have found them yet. So a cluster whose only master-eligible node restarts, or that lost every node, is
  without a master for that interval longer.
- **Before the first heartbeat** of a new term other candidates may still stand and depose the claimant, as in
  Elasticsearch's stateless mode. Elasticsearch's growing, random election delays end this. `cluster.election.duration`
  keeps its default (500 ms), as 5 s made no election faster and many slower. Measured in process with three candidates,
  five runs each, with a delay added to every Aspen transaction and read, one after the other: the time to form a
  cluster, and to replace a lost master once its heartbeat has expired.

  | Delay per transaction, read | 500 ms: form | 500 ms: replace | 5 s: form | 5 s: replace |
  |---|---|---|---|---|
  | none | 0.2 to 0.7 s, once 6.3 s | 0.1 to 0.5 s | 0.1 s | 4.9 to 5.1 s |
  | 10 ms, 2 ms | 2.4 to 2.5 s, once 8.4 s | 1.6 to 1.9 s | 2.4 to 2.5 s | 1.5 to 1.8 s |
  | 40 ms, 5 ms | 6.8 to 6.9 s | 3.9 to 4.8 s | 10.6 to 20.9 s | 4.4 to 9.4 s |
  | 100 ms, 10 ms | 15.5 to 23.2 s | 8.8 to 10.1 s | 18.3 s (one run) | 12.4 s (one run) |

- **The persisted state (implemented: `AspenPersistedState`, `AspenStateTenure`, `AspenClusterStateService`).** Only the
  elected master stores states, in the state index, in Elasticsearch's own format. Every other node keeps its term and
  its accepted state in memory and restarts at term 0 with no state, which is safe as terms are granted by the record.
  A master-eligible node starts with itself as the voting configuration, as Elasticsearch refuses joins without one, and
  with an uncommitted cluster UUID, which becomes the cluster's if it starts one. Data paths get the node metadata file
  only, for the node's ID.
- **Loading.** A new master takes the index's `write.lock` with its term as the lock token, then reads: from then on no
  earlier master can commit, so what it reads is the last state stored: lucene-aspen's reads under the lock are settled,
  where ordinary ones can miss a commit that some stores have not applied yet. It checks the index with `CheckIndex` (a
  read that fails there is reported as such, not as a corrupt index, and so is a takeover during the check, after which
  the next master deletes files of the commit being checked), and upgrades and prepares the state as a node's
  start does (unknown settings are archived). It keeps the state it accepted itself if that is as new or newer, by term,
  then version. Otherwise it takes the stored one, which then goes through Elasticsearch's gateway recovery as after a
  full restart, with every shard allocated afresh, even if the data nodes kept running. It takes it at the higher of the
  two versions: a master may only publish versions above the one it last accepted, which a state that was never stored
  can have raised. It replaces the voters stored, the last master's, with its own. Loading has 30 s. Any failure fails
  the election, and none passes for the absence of a state: only an index proven to have no commit is a new cluster, and
  not for a node that is already in one.
- **Writing.** A term's first write stores the whole state, later ones what changed, each a Lucene commit, so a reader
  sees the old state or the new one. The coordinator waits at most 20 s. A write that failed or was given up ends the
  term's writes: the master stands down, and the writer is closed in the background. It may still commit, and the
  next master, which takes the lock from it without waiting, on the same node or another, then goes on from that state.
  No failure of Aspen ends the process, as Elasticsearch's own handling of a failed commit does.
- **Rolling upgrades.** A state written by a newer version is refused, as Elasticsearch refuses a newer data path. So
  once an upgraded node has been master, the older ones can no longer be elected: during a rolling upgrade, an upgraded
  master-eligible node must stay up. There is no way back to the older version. Checks added by a newer plugin hold only
  once the master has it: an older master may still accept a settings update that takes the store type or the allocator
  from an Aspen index, and an upgraded node then fails that index's shards.
- **Threads.** The coordinator calls with its mutex held, so a call only starts work on the plugin's executor. Listeners
  complete on Elasticsearch's generic pool, in the caller's thread context: they may wait for that mutex, and must send
  requests in the system context. Only the write of a state blocks the caller, as the coordinator needs its outcome. A
  call's limit includes the wait for a connection to Aspen, so node startup never waits.

### What comes back

New nodes with the cluster's name, the Aspen client config and the mode's settings bring the cluster back. They need no
old disk, name or address, and no `cluster.initial_master_nodes`.

- **Back:** the cluster UUID; every acknowledged document of an index with `index.translog.durability: request`
  (flushed or not, updates, deletes and failure stores included) with its version, sequence number and term; and all
  stored metadata: persistent settings, templates, pipelines, scripts, data streams, aliases, mappings, tombstones and
  the Aspen deletions still to do, which the new master carries out. Terms only rise, so an old node that is still
  running can write neither a state nor a document once it is replaced, and rejoins as a follower.
- **A write under way** when the cluster was lost, not acknowledged, may be there or not, whole either way.
- **Not back,** as it is not stored, or belonged to the nodes: node IDs, transient settings, the routing table (each
  shard is allocated afresh, its primary to any node allowed to have it), tasks in flight, scrolls and points in time.
  Persistent tasks are kept and assigned to new nodes.
- **An index deleted just before,** with its deletion stored but not yet its entry, leaves its Aspen index behind: the
  first of the "Known gaps" in deleting Aspen indexes, which losing every node hits as losing the master does.

### Recovering a lost cluster

**Back up, apart from Aspen,** the whole config directory of a node of each kind. It has what a node needs before it
reaches Aspen, or keeps only in files:

- `elasticsearch.yml`: at least `cluster.name`, the Aspen settings and the security settings;
- the keystore, with the passwords of the certificates and of anything else kept there;
- the certificates and keys that `elasticsearch.yml` names;
- the Aspen client config that `aspen.client.config` names;
- the users, roles and role mappings kept in files (`users`, `users_roles`, `roles.yml`, `role_mapping.yml`), if used;
- the files that analyzers read: synonyms, stop words and other word lists, hyphenation patterns, `hunspell`
  dictionaries. The cluster state has only their paths, and an index whose analyzer misses its file cannot start its
  shards.

Native users, roles and API keys, passwords included, are in the security indices, so in Aspen. So is the password of
`elastic` once it has been set through the API; until then it is the keystore's `bootstrap.password`. Nodes that
configure their own security at their first start each make their own certificates, so give new nodes the backed-up
ones. And Aspen's own data must have survived: if its hosts shared machines with Elasticsearch, its redundancy has to
outlive the machines lost.

**Protect Aspen, and the client config that reaches it, as you would a master's disk:** they now hold the security
indices, the cluster state and the term record, and whoever can write that record can depose the master.

**Then:**

1. Check that Aspen is up. Old nodes that still run need not be stopped: they are fenced once replaced.
2. Install Elasticsearch, this plugin and every other plugin the cluster used on the new machines, in the versions the
   cluster last ran or newer, with empty data paths. An older version is refused.
3. Put the backed-up files in place. Keep `cluster.name` exactly as it was. Point `discovery.seed_hosts` at the new
   nodes. Node names and addresses may change. Leave `cluster.initial_master_nodes` out.
4. Start the nodes. One that is master-eligible and holds data is enough to begin.
5. Wait for a master: its log has `elected-as-master`, then `recovered [n] indices into cluster_state`. Logins fail
   until the security index is back, some seconds later.
6. Check that it is the old cluster: `GET /` shows its `cluster_uuid`. A log line `recovered [0] indices` means a new,
   empty one, in which the old users do not exist: stop the nodes, correct `cluster.name` or the Aspen client config,
   and empty their data paths, which a wrong name has marked. The old state is untouched.
7. Watch `GET _cluster/health`. An index filtered to nodes that are gone (by name, ID, address or attribute) stays
   unassigned, as in any cluster, until the filter is changed: `GET _cluster/allocation/explain` names it. Set transient
   settings again.

A message that the state is damaged or missing (`ClusterStateDamaged`, `ClusterStateMissing`) means that Aspen lost
data or that something deleted it. No new cluster is started over it, and nothing is changed.

**How long it takes,** measured by `scripts/check-plugin-cluster-state.sh` on one machine: one Aspen host with three
replicas on one NVMe drive, two new nodes installed beforehand and started at once, about 10 small indices, default
heartbeats and leases. From the `kill -9` of the old nodes, in 8 runs before nodes without a state waited one heartbeat
interval longer (see "Elections without a state"), and in one run since:

| Until | 8 runs before | One run since |
|---|---|---|
| a new master is elected | 20 to 31 s | 38 s |
| the user can log in | 33 to 50 s | 47 s |
| every index is green | 40 to 61 s | 48 s |

- **The master.** The new nodes have no state, so the wait is for the last heartbeat to be 45 s old. It was up to 15 s
  old at the kill, so this is 30 to 45 s and an election. Starting a node took about 18 s, which passed during that
  wait.
- **The shards.** They need not wait for the old nodes' leases, as each primary has a higher term. A primary with
  nothing to replay took about 1 s. One with operations to replay, 1 or 250 of them, took 9 to 27 s, as Elasticsearch
  flushes them first and each small file of that commit takes several Aspen transactions (`Backlog.txt` item 15). More
  or larger shards take longer: a node recovers four primaries at a time by default.
- **Elections that overlap cost no more.** Two candidates can disturb each other, and one can win a second term while it
  still loads the state for the first. That first load then fails, as it must, and the node stays the master of the
  newer term (a fork change). Of 16 new clusters formed by two nodes started together, 6 met this, and all 16 formed in
  20 to 22 s from the nodes' start. Before the change such a failure cost another 30 s.

### What the mode costs

- **An Aspen outage can stop the whole cluster.** Every index is in Aspen, and a master that has a state to write
  stands down when it cannot.
- **Each cluster state update waits for Aspen:** about 117 ms at the median for one commit with 10 to 5,000 indices, on
  one machine (the spec has the measurements), where a local disk took 64 to 81 ms.
- **Replacing a lost master waits for its heartbeat to expire,** 30 s after the last one by default, in a crash or a
  clean stop, and 45 s if no master-eligible node that is left has a state. Without the mode the other nodes notice a
  closed connection at once.
- **Replacing a master can still restart every shard of a healthy cluster,** if the new one has no state. It then loads
  the stored one, which has no routing table, and the cluster goes through gateway recovery (see "Loading"): every
  primary is allocated afresh and opened again from Aspen, though its node never stopped. No data is lost, but until its
  primary is back each shard serves nothing: about 1 s for one with nothing to replay, 9 to 27 s for one with operations
  to replay, and four at a time on each node. A node that followed the old master and has its last state goes on from
  that, and the shards stay. A node without a state waits one heartbeat interval longer to let such a node win (see
  "Elections without a state"), so this happens only where no other master-eligible node has a state, always when the
  only one restarts, or where none that has one wins within that interval: while Aspen is slow, with a
  `heartbeat_frequency` of a few seconds or less, or with clocks that differ. Run three master-eligible nodes.
- **The clocks of master-eligible nodes must agree.** A heartbeat carries the time of the master's clock, and a
  candidate compares it with its own. The heartbeat has expired for it once its clock is `heartbeat_frequency` times
  `max_missed_heartbeats` past that time, 30 s by default. So a node whose clock is ahead of the master's by that much
  finds every heartbeat expired, and one ahead by more than the expiry less one `heartbeat_frequency`, 15 s by default,
  finds those expired that are old enough. For a node without a state both limits are one `heartbeat_frequency` higher,
  45 s and 30 s. Such a node deposes a healthy master if it stands while it has none itself: when it starts, before it
  has found the master, or when it has lost touch with it. In the first case it has no state either, with the cost
  above. A master whose clock is ahead is replaced later by as much. Keep the clocks within a small fraction of the
  expiry, a second or so, as NTP does.
- **The state has one logical copy,** protected by Aspen's redundancy, instead of one on each master-eligible node.
  Snapshots remain the protection against logical damage.
- **The restrictions of "Every index in Aspen",** below, and of rolling upgrades, above.
- **A dead cluster's state stays in Aspen** until it is removed by hand. There is no tool for it.

### Every index in Aspen

In the mode an index on local disks would be lost with the machines, though the cluster comes back. So every index is an
Aspen index, or is refused with a message that names the mode or the Aspen setting at fault (`AspenEveryIndex`). Without
the mode none of this is there.

- **New indices.** A second setting provider, which overrules templates and requests, writes `index.aspen.enabled: true`
  and `index.auto_expand_replicas: false`; the first one, which does not, then adds what it adds to any Aspen index: the
  store type, the allocator, no node-left delay, and 0 replicas unless a request or template sets a count. This holds
  for created, auto-created and rolled over indices, data streams, system indices and system data streams.
- **Failure stores.** Elasticsearch drops providers' settings from a failure index, so both providers declare that
  theirs stay (`keepsSettingsOnFailureIndices`). Its own request for one asks for `auto_expand_replicas: 0-1`, which
  only an overruling provider changes.
- **`auto_expand_replicas` is written on every index,** not only over another value. An enrich policy's run updates its
  index to `0-all` but keeps existing values, so the `false` stands and the write block of the same update applies. An
  update that would turn it on is refused, as for any Aspen index, on open and closed indices.
- **Another store is refused, not overruled,** so that whoever asked for it learns of it: `index.aspen.enabled: false`,
  or an `index.store.type` other than `aspen`. In a composable template too, when it is put. Elasticsearch asks no
  provider about a component or legacy template by itself. A component template is refused through the composable
  templates that use it: when one of them is put, or when the component is updated. With a legacy one it is the first
  index made from it that is refused.
- **Templates that expand replicas are accepted,** as many of Elasticsearch's own do. When it validates a composable
  template, Elasticsearch lets the template's values win over even an overruling provider's, so with the mode's settings
  added such a template would be an Aspen index's with replicas that expand, and refused. The providers therefore add
  nothing of the mode's for `MetadataIndexTemplateService.VALIDATE_INDEX_NAME`. A template that sets
  `index.aspen.enabled: true` itself and expands replicas is still refused, as without the mode.
- **The net.** `beforeIndexAddedToCluster`, which Elasticsearch calls on the master with a new index's final settings,
  refuses one that is not an Aspen index. It covers resizes, for which no provider runs, and whatever else a provider
  misses.
- **Restores.** Only the snapshot of an Aspen index restores, and it must keep the store type and the allocator, and not
  gain replicas that expand. So mounting a searchable snapshot is refused, and with it ILM's `searchable_snapshot` and
  the data stream lifecycle's move to frozen, which keep the index in Aspen and report the failure. (That move first
  clones an index that has replicas, which is refused too.) Following another cluster's index is a restore as well. If
  the leader is not in Aspen it is refused for that. If it is, the follower would be an Aspen index, but both plugins
  would supply its engine and no shard could start, so it is refused by name.
- **Settings updates** cannot take the store type or the allocator from an index, as for any Aspen index (see "The
  store").
- **Dangling indices** are not imported: a `MappedActionFilter` refuses the request.
- **Split and clone** are refused as for any Aspen index, and a shrink gives an Aspen index.
- **An index that is there already.** Should the state loaded hold an index that is not in Aspen, from before these
  checks or past them, the elected master warns of it (`AspenPlainIndexWarning`), once per index for as long as its
  process runs, and it goes on working from the local disks. The warning says to reindex it and delete it.
- **An index that lost its store type or its allocator** but has `index.aspen.enabled` gets another warning. Its data is
  in Aspen, though its shards are not recovered from there, so it must not be deleted, which deletes the data, nor
  reindexed, which copies nothing from shards that are not active. The remedies are tested:
  - The store type: `PUT <index>/_settings?reopen=true` with `index.store.type: aspen`, or without `reopen` while the
    index is closed.
  - The allocator is a private setting, which no update can set. For each primary that is not active, first make sure
    that the node that last held it is stopped or back in the cluster: two live primaries can lose acknowledged updates
    (see "Allocation"). Under that condition `POST _cluster/reroute` with `allocate_stale_primary` and
    `accept_data_loss: true`, on a node that had the shard, opens it from Aspen with every document. Elasticsearch asks
    for the shard's local metadata, so after losing every disk no node will do: leave the index as it is. Its data is
    intact in Aspen, but no supported command opens it, and only an earlier snapshot helps, restored under another name,
    as a restore over the closed index keeps its UUID and so overwrites its Aspen data. Never use
    `allocate_empty_primary`, which erases the data in Aspen. Once every primary is active, snapshot the index, and
    restore it under another name with `index.allocation.existing_shards_allocator: aspen` in `index_settings`. The old
    index can be deleted once the restored one is green and has every document.
  - Both: the store type first.
- `cluster.system_indices.auto_expand_replicas` wins over every provider. A node with it does not start (see "Guards");
  set in a running cluster, it makes the creation of system indices fail, naming `index.auto_expand_replicas`.

## Constraints

- **Elasticsearch version.** The fork tracks Elasticsearch main, now 9.7.0-SNAPSHOT, built with JDK 21. Builds for
  released 9.x versions are not planned yet (`Backlog.txt` item 5).
- **Lucene.** Elasticsearch main is on Lucene 10.5.2; lucene-aspen builds against 10.6.1 and runs on 10.5 and later
  10.x, so the plugin runs it on Elasticsearch's Lucene. Stage 0 found that it did not: its NRT reader matched on
  `CorruptSegmentInfoException`, which only 10.6 has, and on 10.5.2 its NRT reader and mirror suites hung. lucene-aspen
  now matches on the superclass both versions have, and runs its suite on 10.5.2 as well as 10.6.1 (`sbt
  -Dlucene.test.version=10.5.2 test`; lucene-aspen's `docs/Design.md`, "Operational requirements"). When
  Elasticsearch main moves to Lucene 10.6 (its `lucene_snapshot` branch already has 10.6.0), the two agree again.
- **Licences.** The plugin is LGPL-2.1. The fork's changes are Elasticsearch server code under its licences (AGPL-3.0,
  SSPL-1.0 or the Elastic License 2.0). Nothing is copied from `x-pack/`, which is under the Elastic License 2.0 only.
- **Crash-only.** No clean-shutdown step is relied on; anything released on close also expires on its own. A shard
  never needs a local file to recover.

## Packaging (implemented)

- **The zip** (`sbt pluginZip`): `plugin-descriptor.properties`, `entitlement-policy.yaml` and one assembly jar of this
  project, lucene-aspen, Aspen and their dependencies, without Elasticsearch or Lucene (both `Provided`).
- **The descriptor.** `build.sbt` (`pluginDescriptor`) fills in `src/main/plugin/plugin-descriptor.properties` from
  the build's values, as a generated resource, so the tests read the same file the zip carries. Elasticsearch compares
  `elasticsearch.version` with its release version, without the `-SNAPSHOT` qualifier a local build carries, so the
  descriptor gets the build's Elasticsearch version with that qualifier removed (`9.7.0`): the version is kept in one
  place. `AspenPluginSuite` checks it equals the release of the Elasticsearch on the classpath, and that the descriptor's
  class is a `Plugin` that constructs.
- **Entitlements.** Elasticsearch 9 enforces entitlements instead of the security manager. The plugin loads in the
  unnamed module, so its policy grants scope `ALL-UNNAMED`, which covers every bundled jar:
  - `outbound_network`: Aspen's client connects to Aspen's hosts;
  - `manage_threads`: Aspen, Netty and Scala's global execution context start threads;
  - `load_native_libraries`: zstd-jni, and Netty's native transports (QUIC's quiche, which Aspen's client needs, and
    epoll);
  - `files`, read-write, `relative_path: "aspen-cache"` relative to `data`: lucene-aspen's block cache keeps its disk
    tier there (`aspen.cache.disk_size`, stage 4). Only that folder, not the whole data path. The direct-memory
    check's read of the JVM's `MaxDirectMemorySize` (through `HotSpotDiagnosticMXBean`) needs no grant: none is
    refused at runtime;
  - `files`, read-write, `relative_path: "indices"` relative to `data`: a hot node's mirror of a shard is the folder
    `aspen-mirror` in the shard's folder (`data/indices/<index uuid>/<shard>/aspen-mirror`), which lucene-aspen
    creates and writes. Observed: without it the first mirror fails with a `NotEntitledException` for a write under
    that folder and the shard never starts. Granted on `indices` whole: the shard folders are made by Elasticsearch,
    so the grant cannot be narrower than the folder they are in;
  - `files`, read-write, `relative_path: "aspen-mirror-trash"` relative to `data`: a node that turns warm moves the
    leftover mirrors of its shards there (outside every shard folder) and deletes them in the background. Observed
    by restarting a hot node as warm in `check-plugin-aspen.sh`: a `NotEntitledException` for a write to that folder.
  The mirror's free-space floor needs file system sizes, which `read_store_attributes` guards, an entitlement a plugin
  cannot be granted (the policy parser does not know it: it is Elasticsearch's own, for its server modules). So the
  plugin reads them through Elasticsearch's `Environment`: `Environment.getFileStore(...).getTotalSpace` for the
  watermark's share of the disk (`AspenMirrors.floorBytes`), and `Environment.getUsableSpace` as the `usableSpace`
  function of lucene-aspen's `MirrorOptions` (its default reads `FileStore.getUsableSpace` itself and is denied
  here). The caller of the read is then Elasticsearch's server code, which is entitled; getting the `FileStore` is not
  checked, only reading its attributes. `AspenTranslog`'s disk space check reads the same way. Installing the plugin
  lists the grants for the operator to accept; `AspenPluginSuite` pins the policy and Elasticsearch accepts it (the
  load check).
  They are enough at runtime: `check-plugin-aspen.sh` runs the client against a real Aspen system with entitlements
  enforced and finds no `NotEntitledException` (the hot tier's mirrors included); quiche, epoll and zstd-jni all load.
- **No shading.** Elasticsearch's `lib/` holds none of the bundled libraries, where OpenSearch's held protobuf and
  reactor, which the OpenSearch plugin shades (Netty clashed in neither: both keep it in a module), so nothing is shaded
  (`build.sbt`, `shadedPackages`). zstd-jni is bundled: Elasticsearch's
  `lib/` does not have it, and its JNI binds by class name.
- **Netty's JVM-wide settings.** Elasticsearch's launcher sets `io.netty.noUnsafe=true`,
  `io.netty.noKeySetOptimization=true` and `io.netty.recycler.maxCapacityPerThread=0` as system properties
  (`SystemJvmOptions`). They apply to every Netty in the node's JVM, the plugin's bundled Netty (Aspen's client) too,
  but not in `sbt test`, whose JVM has none of them. They do not break the Aspen client: `check-plugin-aspen.sh` runs
  it under them against a real Aspen system (connection, indexing, snapshot, restore, restart, deletion). Their effect
  on its speed is not measured; nothing is overridden.
- **The load check.** `scripts/check-plugin-loads.sh ../elasticsearch` installs the zip into a copy of the fork's local
  distribution, starts a node (security off, a 1 GB heap: Elasticsearch otherwise sizes its heap from the machine's
  memory) and checks for the "loaded plugin" line, the plugin's linkage check line, and no jar hell or entitlement
  error.
- **The real Aspen check.** `scripts/check-plugin-aspen.sh ../elasticsearch ../aspen` bootstraps a one-host Aspen
  system from the Aspen checkout on fixed free ports, installs the zip into two copies of the local distribution, and
  runs two nodes connected to it: an Aspen index of two shards created, indexed and searched with no local `index/` or
  `translog/` folder; a snapshot and a restore under a new name, and a restore changing the store type refused with
  nothing created; a one-shard index with one search replica, searched with `preference=_only_nodes` on each node
  after a refresh (both find every document, no local folder); a separated index, with `aspen.node.copies` `index` on
  the master and `search` on the data node: its primary on the first, its replica on the second, a `wait_for` bulk
  whose documents a search then finds; an index of two shards, shrunk to one on the node holding only its replicas with
  its documents unflushed, which the target still holds once the source is deleted; the
  data node, started with a block cache disk tier
  (`aspen.cache.memory_size` and `aspen.cache.disk_size` at 64 MB), has block files in `data/aspen-cache` and the
  master none, and both start with the tier's entitlement; a restart of the data node (reopening its tier); deletion of
  both indices through the cleaner (`aspen_deletions` and its log line). The data node's roles are `data_hot` and
  `data_content`, so it is hot: an index with `_tier_preference: data_hot` pinned to it by name gets an `aspen-mirror`
  under its shard folder within 30 s, holding every file of the shard whole (the segment stats' file count, bytes and
  each extension's largest file, plus the commit's `segments_N`: a failing download, as an entitlement denial causes,
  cannot pass as a mirror), none on the first node; its documents are found; moved to the first node
  (`data_content`) it is found there and the hot node's mirror folder is gone within 30 s; moved back, then the data
  node restarted with `aspen.node.tier: warm`, the index is green with its documents and the leftover mirror is
  deleted (through the trash folder). The hot node runs with this plugin's logger at debug, for the mirror's
  messages. It fails on any entitlement failure and records the native libraries loaded. Everything is in a scratch
  directory and every process is stopped on exit.
- **Losing a cluster on a real Aspen system.** `scripts/check-plugin-cluster-state.sh ../elasticsearch ../aspen` runs
  the full default distribution with security on and the cluster state in Aspen. Two nodes form a cluster; a role, a
  user, an API key, templates, a setting, a script, ILM and SLM policies, a snapshot repository, documents (some
  unflushed), a data stream from Elasticsearch's own `logs` template and an enrich policy are made. The policy is used,
  before and after the loss, on the node that does not hold its index's primary: in an ingest pipeline, in ES|QL and by
  a search. While six clients index and one updates a counter, both nodes' process groups are killed with `kill -9` and
  their homes deleted. Two new nodes, with other names, ports and homes, get only the backed-up files ("Recovering a
  lost cluster"), with no user's password among them. The user and the API key then log in, the cluster UUID, every
  index and the metadata above are the same, every acknowledged document is found by ID, and the cluster takes new
  documents, an index, a user, a policy run and an SLM snapshot. All along every index, the security index included, is
  in Aspen, and no node has an `index/` or `translog/` folder. It fails on an entitlement failure or an index outside
  Aspen, and prints the times and this plugin's warnings. HTTP is without TLS, on the loopback address.

## Testing (implemented)

`sbt test` runs ScalaTest suites against an in-memory Aspen system (Aspen's test fixtures). Elasticsearch's own test
bases (`ESTestCase`, `ESIntegTestCase`) need its randomized runner and Lucene's test framework, which these tests leave
off the classpath (with the runner there, Elasticsearch's `Randomness` fails on every node thread). Instead
`TestCluster` starts `MockNode`s itself, as the OpenSearch plugin's does, and does what `ESTestCase`'s setup would:

- it installs Elasticsearch's logging provider (`LogConfigurator.configureESLogging`);
- the test JVM gets `-Des.nativelibs.path`, pointing at the fork's local distribution's native libraries for this
  platform (libvec, which every shard's codec loads; libzstd);
- and `-Des.set.netty.runtime.available.processors=false`, so several nodes in one JVM do not each set Netty's
  processor count.

Elasticsearch's test framework brings its transport with Netty 4.1, and Aspen brings 4.2, which splits `netty-codec`
into several modules. Left alone, sbt kept 4.1's `netty-codec` and `netty-codec-http` beside 4.2's jars, with classes
in both, so which copy loaded depended on classpath order. `build.sbt` moves those two to 4.2 for the tests, so the
test classpath has one Netty line (`TestClasspathSuite` checks it) and Elasticsearch's transport runs on 4.2 there. In
a real node the two never meet: the transport module and the plugin have their own class loaders.

The in-memory Aspen system runs on its suite's single (serial) execution context, shared by every node of the test's
cluster, so its operations queue behind each other: Aspen work that runs alongside a busy writer (whose every write
syncs the translog) takes many times longer than it would alone, and far longer under the whole test run's load. A
primary relocation's pre-flush, run while a test's indexer writes, has taken over 30 s that way (queueing alone: no
transaction conflicts were counted), so moves made while an `Indexer` writes are bounded by
`MoveWhileIndexingTimeout` (90 s) rather than the usual 30 s; a real Aspen system runs such operations in parallel.

The translog and engine suites drive Elasticsearch's own classes without its test bases: the translog suites drive
`AspenTranslog` directly, as `TranslogTests` drives `Translog`, and `EngineFixture` builds `InternalEngine` through
`AspenEngineFactory` the way `EngineTestCase.config` does (a mapper service, a codec, a thread pool, the provider on its
`EngineConfig`). They cover crash and replay, takeovers by term (including one during the old engine's flush, and an
engine waiting for a live writer's lease), acknowledgements waiting for durability, batched bulks replayed and read by
row, generation rolls and trims at flush, and no file under the shard's translog path. `AspenSearchEngineSuite` runs a
primary engine and a search engine over two directories of one Aspen index: what the replica shows and when, the
term-and-generation listener's ordering (a refresh held in flight by the warmer cannot complete a listener added after
it began), a listener for a term not yet shown completing once it is published, listeners added during a refresh
queueing at most one more and no retry once every listener has completed, Aspen failing a refresh, a refresh that fails
(in Aspen's poll, or wrapping the reader it found) or keeps its reader behind completing neither a term listener nor
Elasticsearch's own `RefreshListeners` (a `wait_for` location), nor scheduling a retry for listeners added while it ran,
a shown point's state failing to read, force merges as no-ops, a corruption failing the replica's engine reported as
itself (the corruption marker refused without a warning), and that the replica never locks, sets a token or writes;
and announcements: the replica's reader version equal to the primary's published `SegmentInfos` version (an
announcement of the shown point is already shown, reading nothing), `refreshNeeded` false after a poll and true after
the fallback interval or at an unshown announcement, `refreshForAnnouncement` showing it, an announcement arriving while
a poll that already read Aspen is held in flight still leading to a poll that shows it, and a refresh that keeps its
reader behind or fails leaving the announcement unshown; and being held, with a stubbed wake: a held replica needing a
refresh, `maybeRefresh` waking the primary without blocking and then showing its writes, calls during a wake sharing it,
polls while held or during a wake completing no waiting search, asks refused during a wake and not confirmed after one,
a failed wake retried, one that the primary's node does not know ending the hold, a poll failing after a wake, and the
engine closing during a wake or between its attempts. `AspenPrimaryEngineSuite` has each publishing refresh announcing
the point's term and version once, the first publish after translog recovery announced, nothing announced for a refresh
with nothing new or without a search copy, and a failed publish announcing only once its retry succeeds;
`AspenAnnouncerSuite` the announcer's coalescing (one in flight, the newest waiting) and a throwing send counting as
ended. `AspenPrimaryEngineSuite` also has an old primary that only refreshes after a new writer took the index over,
which fails its engine for the fence, and the primary's warming (through a recording warm, and the real one filling a
block cache): the first warm whole and in the background (a close and the next engine's open not waiting for it), later
warms against the previous reader, none for a refresh with nothing new, a flush, a hand-off or translog recovery, none
with warming off, failing and interrupted warms, and every reader released when the engine closes or fails mid-warm, and
whether the primary may go search-idle: as its shard gains and loses a search copy and that copy consents, with an
explicit interval, and missing from the cluster state; and its wakes (the consent dropped before the publish, the point
answered, a failed publish failing the wake). `AspenHoldBackSuite` covers which copies are asked, and when, and which
answers count (refusals' delays, failed asks, wakes overtaking an ask, copies that come and go), and `AspenHoldSuite`
the replica's mark, its confirmation and the one wake at a time. `AspenSearchCopiesSuite` checks which
copies in a routing table are assigned search copies: unpromotable ones, initializing, started or relocating (twice),
not an unassigned one or a promotable replica, and none known for a shard missing from the state (another index uuid, a
shard id past the count).
`AspenNodeCacheSuite` covers the node's cache from its settings (none: the shared cache; the direct-memory check; the
disk tier, on data nodes only, and one in use), and `AspenNodeConnectionSuite` its wiring: one cache across connection
retries, the warming limits reaching the directories, settings on a node without a client ignored with a warning, and
the cache closed with the plugin. `AspenReplicaSuite` runs Aspen indices with replicas on three nodes: roles from the
routing table, recoveries that copy nothing, no `write.lock` or token on a replica's directory, searches on each replica
after `_refresh`, `refresh=true` and `refresh=wait_for` (forcing a refresh, and not: the scheduled refresh) and within
five intervals without one, realtime get, multi-get, term vectors and multi term vectors on a replica (term vectors also
on a replica of shard 1 whose primary is on another node), a search-idle replica's next search, a search-idle primary
without replicas (under the 5 s default, which the test checks is a default and not explicit; scheduled refreshes
skipped for more than an interval, found at its next search, a `wait_for` write, a replica added or removed,
an unassigned replica not counting, a relocation with unshown writes), replica count changes, a plain index's `DEFAULT`
replicas recovered by copying files, `auto_expand_replicas` still refused, replica moves by reroute, by an exclusion
filter and by the balancer onto a new node (copying nothing), a replica's node lost, the primary's node lost (a higher
term, no document lost, an explicit refresh reaching the reallocated replica), Aspen unreachable from a replica's node
(through the search engine's refresh hook: the replica keeps serving and catches up) and at a replica's open on one node
(the test plugin's per-node `failOpensOn`: the allocation is retried), closing and reopening, deleting, restoring a
snapshot with a replica, and `_forcemerge` to one segment failing no copy, the replicas then showing one segment; and
pushed refreshes (fallback interval 1 h, the replica's polls counted through the search engine's refresh hook): a
document becoming searchable on a replica through the push alone, no poll on a replica of an index with no writes, a
search-idle replica (the 5 s default interval, since an explicit one disables search-idle skipping) not polling on a
push and finding the document at its next search, a burst of `wait_for` writes each announced completing with every
document found, and, with announcements dropped (`TransportAspenPublishedAction.dropped`) and a short fallback
interval, a replica catching up at its fallback poll. `AspenGroupIdleSuite` runs shards going search-idle as a group
(the default interval, `index.search.idle.after` 1 s): with one and two replicas the primary holds writes back and each
replica's next search finds them, on a separated index too; one searched replica of two, a searched primary (which asks
nobody), failing asks or an explicit interval keep refreshes going; a date range query that `can_match` would skip on
what a held replica shows; an explicit refresh while held, then more writes; wakes failing for a while, or until the
index is deleted; ten searches sharing a wake; a replica added to an idle group, its wake answered, failing or never
answered, or unknown to the primary's node; an ask not from the primary's node; the primary moved, and its node lost; a
replica never inactive; `index.search.idle.after` 0; and non-realtime gets and multi-gets alone catching a held replica
up and keeping it from being held, where realtime ones leave the group idle.
`AspenStoreSettingsSuite` checks the fallback setting's key,
default, minimum, and that it is a dynamic index setting.

The store suites run `TestCluster`s over the in-memory Aspen system (`withAspenCluster`): each node's plugin is
`TestAspenPlugin`, whose client is the suite's in-memory system (`TestAspenSystems`, by the node setting
`aspen.test.system`) and whose directories are wrapped to simulate a crashed process (leases no longer renewed, writes
failing, nothing released). They cover the settings and refusals, creation, indexing and search, restarts (clean and
crashed: no failed allocation and no `write.lock` wait), lost primaries, primary moves (`AspenMoveSuite`: a reroute
`move` while a client indexes, with a search replica, an exclusion filter, rebalancing, a node replacement, twice in a
row, `refresh_interval` -1, a realtime get after the move, searches during the hand-off, and a plain index still
copying files), aborted relocations and failover meeting relocation (`AspenRelocationFailureSuite`, through test hooks
on `TransportAspenPrimaryRelocationAction` and a failing `write.lock` release in the test plugin's directories),
closed indices, deletion (unassigned shards, closed indices, master failover, a straggler's lease; and, in unit suites
over the in-memory system, the cleaner's deletion steps: unforced retries, the forced delete, backoff, stopping on
losing mastership), an empty primary forced while the crashed holder's lease lives, snapshots and restores, and no
Aspen call on the cluster applier thread (`AspenApplierSuite`, through a recorder on every directory call and open of
the test system).

Every index in Aspen: `AspenEveryIndexSuite` brings indices into a cluster in the mode in each way its test classpath
allows, a failure store with a failed document among them, and checks that they are in Aspen and not on disk, or
refused. It puts a plain index into the cluster state past the checks, to try the net, a restore and the warning. Enrich
and cross-cluster replication are not on that classpath: their requests are imitated.

Losing everything: `AspenClusterRecoverySuite` loses every node, with its disk, of clusters of three and of one, twice
over, and compares what new nodes have with what was acknowledged: each document by get and by search, and all stored
metadata as a whole, but for a list of expected differences. It also loses all under load, and the only node at each
Aspen transaction of a cluster state write and of a document's. A lost node's client is cut off first (`NodeLink`), so
its close leaves nothing in Aspen that a killed process would not. An old master is kept running, unreachable for the
new nodes: its states and documents are refused once it is replaced, what it acknowledged is kept, and it rejoins as a
follower. One test has it store a state between the new master's claim of its term and its lock on the state index,
which fails if the state is read before the lock is taken.

On a real Aspen system `scripts/check-plugin-cluster-state.sh` does the same with `kill -9` (see "Packaging", "Losing
a cluster on a real Aspen system").

Shrink: `AspenShrinkSuite` shrinks indices whose documents are in no commit: updates and deletes kept, the target
intact once its source is deleted and the node restarted; on a node holding only the source's replicas, hot or not;
a flush of the primary that fails and a copy that fails midway, both retried; a separated index gathered on a search
node; empty shards, a shrink of a shrunk index, the default replica, and a force merge before the source is deleted.
`AspenFlushActionSuite` and `AspenSearchEngineSuite` cover the primary's flush for a replica, `AspenClusterSuite` the
refusals.

Separated indices: `AspenPlacementSuite` runs clusters whose nodes set `aspen.node.copies` (each kind of copy on its
kind of node, other indices ignoring the setting, copies left unassigned with the reason until a suitable node joins, a
move to the wrong node refused, a node restarted with another value). `AspenSeparatedSuite` checks the roles, that no
search reaches the primary (its query count, with `_local` too), `wait_for` and `refresh=true` without a flush, realtime
reads and `_update`, no warming on the primary (Elasticsearch's warmer stats and its directory's options), a move while
indexing, `_forcemerge`, close and reopen, and deletion. `AspenSeparatedFailureSuite` covers writes with no search node,
an explicit `wait_for_active_shards` of 1, and the loss of a search node and of an ingest node under a writer.
`AspenSnapshotSuite` converts an index both ways by restore. The settings, roles, decider, directory options and flush
listener have unit tests in `AspenStoreSettingsSuite`, `AspenNodeSettingsSuite`, `AspenRoleStrategySuite`,
`AspenCopiesDeciderSuite`, `AspenDirectoryFactorySuite`, `AspenServeFirstWaitSuite` and `AspenPrimaryEngineSuite`.

## Key trade-offs

- **Search replicas are never promoted.** A lost primary is allocated afresh on any node; with nothing to copy and
  takeovers ordered by primary term, that is as fast as promotion would be.
- **Replicas for search only.** A replica adds search capacity, not availability: when a primary is lost,
  Elasticsearch unassigns its search replicas too, and they reopen once the new primary starts, which it does at
  once on another node, without copying. Until then, with replicas or without (an Aspen index's default), the shard
  is unavailable.
- **Replicas lag their primary by a round trip.** A searched replica polls Aspen when its primary announces a publish
  (see "Pushed refreshes"): it shows a point about one network round trip after the primary's refresh returns, so
  within about one refresh interval of a write (5 s by default); explicit refreshes, `refresh=true` and
  `refresh=wait_for` reach it at once, as before. A lost announcement leaves it behind by at most the fallback interval
  (`index.aspen.replica_fallback_poll_interval`, 30 s) plus one refresh interval. Limits:
  - An explicit `index.refresh_interval` means "refresh on schedule even when idle", as in Elasticsearch
    (`IndexSettings.isExplicitRefresh`): the primary of such an index keeps refreshing while it has replicas, and a
    search-idle replica polls on each announcement. Aspen indices default to 5 s without writing the setting, so this
    applies only to an index that sets it.
  - Explicit and `wait_for` refreshes typically cost a replica two polls (the announcement's, then the unpromotable
    refresh's; see "Pushed refreshes").
  - A new replica can miss an announcement published between its engine's opening read of the newest point and the
    engine's install on its shard (the handler finds no search engine yet and ignores it); it catches up at the next
    publish, or at its fallback poll (30 s by default).
- **The first search after a quiet spell waits for the primary.** Without an explicit `index.refresh_interval`, a shard
  of an Aspen index goes search-idle once none of its copies has been searched for `index.search.idle.after` (30 s by
  default), with search replicas as without (see "Group-wide search idling"). The next search on a replica then takes a
  primary refresh, a publish and a poll longer, and waits for as long as the primary cannot answer, on a separated index
  too. In exchange, an index that is written and rarely searched refreshes for nobody. Setting `index.refresh_interval`
  explicitly, even to 5 s, opts out. What is read then:
  - Such a search sees every write acknowledged before the primary's refresh began. One that arrives while a wake is
    under way shares it, as searches share a refresh in Elasticsearch, so it may miss a write made since that refresh
    began.
  - Some reads never wait on a search replica, in Elasticsearch's own code, and show what the replica last showed,
    however old. `_field_caps` with an index filter, `_terms_enum`, `_validate/query` and ES|QL lookup joins count as
    searches, so the replica catches up within about one refresh interval. So it does after a get or multi-get with
    `realtime: false`, which the plugin counts itself (see "Group-wide search idling"): the first after a quiet spell
    may be old, and while they go on the replica does not idle. That needs a scheduled refresh within
    `index.search.idle.after` of such a get: with that set below the refresh interval, gets further apart than it may
    stay old for longer, and with it 0 they count for nothing. (On a searchable primary such a get waits, as a search
    does; realtime gets, the default, are always current, and end no idleness.)
  - Once `index.max_refresh_listeners` (1000) searches wait on one held replica, Elasticsearch makes no more wait: for
    the next it forces a refresh (`too_many_listeners`), which on a held replica only polls, and then clears the shard's
    pending refresh. That search and every later one see what the replica shows, possibly old, until the wake succeeds
    and its point is shown; those already waiting go on waiting. Waking the primary there would block the calling thread
    on the network.
- **Separated indices trade search availability for isolation.** Limits, for an index with
  `index.aspen.primary_searchable: false`:
  - Losing an ingest node interrupts searches on its shards too, for the seconds of the failover, though their search
    nodes are up: Elasticsearch unassigns a lost primary's search replicas (`Backlog.txt` item 1 would keep them).
  - It needs two data nodes: Elasticsearch keeps a shard's copies on different nodes, so on one it cannot be searched.
  - Creating or opening an index waits for its primaries, not for a replica (`wait_for_active_shards` on the request
    still can), so a search sent right after it may fail until a replica has started.
  - `index.write.wait_for_active_shards` set to 1 or more, or reset to null (Elasticsearch's 1), refuses writes while
    that many replicas are not active. A restore or a shrink that separates an index must
    set it to 0 itself.
  - An ILM `allocate` action with `number_of_replicas: 0` fails.
  - `DesiredBalanceComputer`, simulating disk usage, looks for a moved copy's source by stateless mode's node roles and
    does not find it; so already for every Aspen index's search replicas. It affects the simulation only.
- **A fork.** The plugin runs only on the fork's branch until its changes are accepted upstream; the fork is kept
  small by building on the hooks Elasticsearch already has.

## Open work

All five stages and the cluster state in Aspen are built, and no further item is scheduled. `Todo.txt` lists known gaps
and `Backlog.txt` holds ideas for later.
