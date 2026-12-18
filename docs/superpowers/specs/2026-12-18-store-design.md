# Stage 2: the Aspen store: design

Date: 2026-12-18. `Todo.txt` item 2. Status: designed, not built. Parent:
`docs/superpowers/specs/2026-12-17-lucene-aspen-elasticsearch-design.md` ("The plugin", "Stages", fork change 4).

## Intent

Stage 1 put a shard's translog in Aspen, but only engine-level tests use it: nothing gives a real Elasticsearch shard
an `AspenDirectory`, so no running cluster keeps an index in Aspen. This stage makes `index.aspen.enabled` mean what
it says on a running cluster. Each shard's Lucene index and translog live in one Aspen index. That index is created
when the shard is first allocated and reopened, never copied, when its node restarts or when a lost primary is placed
on another node. It is deleted when the Elasticsearch index is deleted, and snapshots and restores work on it as on
any index. This is the step from "the parts work" to "a cluster can use it". Stage 3 (copy-free replicas,
relocation and failover) builds on it, and is expected to follow soon.

## Goals

- `index.aspen.enabled: true` on a new index gives every shard an `AspenDirectory` (store type `aspen`), over one Aspen
  client per node, and the stage 1 translog.
- A fixed mapping from shard to Aspen index. The Aspen index is created at the shard's first allocation and deleted
  only when Elasticsearch deletes the index, by the elected master, surviving master failover.
- A restarted node, or any other node when a primary's node is lost, reopens the shard's Aspen index at once: the
  plugin's `aspen` existing-shards allocator declines every shard, so the balancer places it without fetching store
  listings, and the higher primary term takes `write.lock` without waiting out the old holder's lease.
- Fork change 4, first part: `IndexMetadataUpdater`'s in-sync assertion accepts a third-party allocator's
  `EXISTING_STORE` reset, not only `stateless`'s.
- Snapshots of Aspen indices, and restores into a new index and over a closed Aspen index, tested.
- `scripts/check-plugin-aspen.sh` runs the distribution against a real Aspen system, which settles the entitlement
  policy at runtime and the effect of Elasticsearch's JVM-wide Netty settings on the Aspen client.
- The three checks stage 1's review left for this stage (`Todo.txt` item 2), each resolved and tested.
- No local file a shard needs: no `index/` and no `translog/` folder under an Aspen shard's path.

## Non-goals (this stage)

- **Replicas and moves of Aspen shards.** Decided with the user (2026-12-18): until stage 3, an Aspen index has no
  replicas and its shards are never moved. Elasticsearch would build a replica or a move target by peer recovery,
  which copies files into what is, for an Aspen index, the same Aspen index, and deletes files the source does not
  list: two writers on live data. Stage 3 lifts both refusals.
- Search engines, both relocation handlers, per-index shard roles: stage 3.
- Caches beyond lucene-aspen's shared block cache, warming, tiers, mirror bytes in disk accounting: stages 4 and 5.
- Shrink, split and clone involving an Aspen index (`Todo.txt` item 8).

## Anti-goals

- Anything that deletes or overwrites a live Aspen index because a node dropped a shard. Deletion is driven only by
  Elasticsearch deleting the index (never `IndexFoldersDeletionListener`, which fires when a node merely drops its
  local copy).
- A second writer on an Aspen index, or a write without `write.lock` at the shard's primary term.
- A fork change for an index that does not opt in, or a plugin work-around for Elasticsearch internals.
- Copying `x-pack/` code. `StatelessExistingShardsAllocator` is read for how the hook is meant to be used.

## Approaches

Scope, decided with the user: **refuse replicas and moves until stage 3** (chosen) over folding stage 3's copy-free
replicas and relocation in now, which would roughly double the stage. Stage 3 follows soon, so the interim cost is
small: draining a node or changing allocation filters does not move Aspen shards, while stopping the node does, as
its primaries reopen elsewhere at once.

How, my call: there is one sensible way, the port of lucene-aspen-opensearch's store plugin (its `docs/Design.md`,
"The store plugin") onto Elasticsearch's hooks, with that plugin's later lessons taken as built (lock tokens instead
of lease waits, the background node connection, bounded applier-thread opens). Elasticsearch needs less fork work
than OpenSearch did: its existing-shards allocator hook replaces OpenSearch's lost-primary and `REMOTE` data-location
fork changes, as a declining allocator never makes the gateway open local files. Rejected: a fork hook to refuse
moves (a plugin `AllocationDecider` does it); per-node deletion on `IndexFoldersDeletionListener` (fires on a dropped
local copy, and never for an index whose shards are all unassigned).

## Design

### Plugin shape

`AspenPlugin` stays the one plugin class and gains `IndexStorePlugin` and `ClusterPlugin`. New parts get classes of
their own, named after the OpenSearch plugin's where they port one (`AspenNodeSettings`, `AspenNodeConnection`,
`AspenNode`, `AspenDirectoryFactory`, `AspenStoreSettings`, `AspenIndexCleaner`, `AspenDeletions`), plus
`AspenShardsAllocator` and `AspenMoveDecider` (suggested names).

### Opting in and index settings

- An `IndexSettingProvider` (`getAdditionalIndexSettingProviders`) adds, to a new index whose request and template
  settings have `index.aspen.enabled: true`:
  - `index.store.type: aspen` (none set);
  - `index.allocation.existing_shards_allocator: aspen`;
  - `index.unassigned.node_left.delayed_timeout: 0` (for stage 3's replicas; harmless now);
  - `index.number_of_replicas: 0` when the request and templates name none, since Elasticsearch's default is 1 and
    replicas are refused in this stage (my call; stage 3 revisits the default).
  It does not overrule request or template settings (`overrulesTemplateAndRequestSettings` false), so explicit values
  win and are then checked.
- Refusals for an `index.aspen.enabled` index, each with a message naming the settings and, for the stage-3 ones,
  saying support comes with copy-free replicas:
  - a store type other than `aspen`, an explicit empty one, and `aspen` without `index.aspen.enabled` (as in the
    OpenSearch plugin; an unset store type passes, so templates may enable Aspen alone);
  - an existing-shards allocator other than `aspen`;
  - `index.number_of_replicas` above 0, at creation and on a settings update (stage 3 lifts it);
  - `index.auto_expand_replicas` set;
  - a resize (shrink, split, clone) whose source or target is an Aspen index (my call to include the source: a local
    target recovers by reading the source's directory, which for an Aspen source would run against the live Aspen
    index).
  Where each check runs is the builder's call. Recon: `MetadataUpdateSettingsService` validates every updated index's
  final settings with dependencies (`indexScopedSettings.validate(finalSettings, true)`), so a validator on
  `index.aspen.enabled` that depends on `index.number_of_replicas` sees replica updates, and
  `IndicesService.verifyIndexMetadata` runs `onIndexModule` on a temporary index for updates. The builder confirms
  both by test.
- Indices without `index.aspen.enabled`, system indices included, are untouched (tested).

### One Aspen client per node

Ported from the OpenSearch plugin as built:

- Node settings, node-scoped and not dynamic (`AspenNodeSettings`): `aspen.client.config` (a path under the node's
  config directory; one outside fails node startup), `aspen.index.metadata_allocator` and
  `aspen.index.content_allocator` (`pool:<uuid>` or `group:<uuid>`, required when the client is configured),
  `aspen.index.chunk_size` (default `8mb`). A malformed value fails node startup.
- `createComponents` starts one shared, memoized connection attempt in the background (`AspenNodeConnection`); an
  unreachable Aspen system keeps only Aspen shards down, never node start or other indices. A failed attempt is
  logged and retried on the next demand, no sooner than 5 s later. The connected `AspenNode` holds the client, the
  shard index configuration, the directory options and the plugin's daemon thread pool.
- Directory options: lucene-aspen's defaults, `holder` the node id, and `lockWait = leaseExpiry +
  leaseRenewInterval`, which matters only at an equal primary term (none occurs in this stage; it is there for stage
  3's aborted hand-offs).
- `newAspenNode` is the overridable factory tests replace with the in-memory system's client, found through a
  test-only node setting, as in the OpenSearch plugin's `TestAspenPlugin` (no test switch in production code).
- Crash-only: `Plugin.close` releases the client best-effort; nothing depends on it.

### Shard to Aspen index: the `aspen` directory factory

- Each shard's Aspen index is named `elasticsearch/<index UUID>/<shard number>`. An index UUID is never reused by a
  new index, so names do not collide across an index's lifetime or across clusters sharing an Aspen system. A restore
  over a closed index keeps that index's UUID (`RestoreService.restoreOverExistingIndex`) and so writes into its
  existing Aspen indexes: tested below.
- `newDirectory(IndexSettings, ShardPath, ShardRouting)` opens the Aspen index, creates it on `NoSuchIndex`, opens
  again when a create loses a race, and returns the `AspenDirectory`. It never wipes: Elasticsearch's recovery decides
  (`StoreRecovery` writes an empty commit for an `EMPTY_STORE` recovery). It runs on the cluster applier thread, so it
  is bounded as in the OpenSearch plugin (2 s waiting for the connection, 10 s for the open, then an `IOException`
  fails the shard and the open finishes in the background, closing anything it opened). `newDirectory` without a
  routing, and any path Elasticsearch uses for non-shard directories, fail clearly for this store type unless the
  builder finds a caller that reaches them for Aspen indices.
- Disk accounting: the returned directory is a `ByteSizeDirectory` whose `estimateSizeInBytes` (the node's local
  bytes) is 0 and whose `estimateDataSetSizeInBytes` is the index's full size, so disk watermarks do not charge a node
  for data in Aspen. Stage 5 adds mirror bytes on hot nodes. The builder checks which of Elasticsearch's size paths
  (`Store.stats`, `ClusterInfo` shard sizes, the disk decider's expected sizes) read which value, and records it.
- Elasticsearch's `IndexStorePlugin.DirectoryFactory` may grow other hooks the builder finds a shard path needs (for
  example a snapshot commit supplier); none is expected.

### Lost primaries and restarts: the `aspen` allocator

- `getExistingShardsAllocators` returns `aspen -> AspenShardsAllocator`, which declines every shard
  (`AllocateUnassignedDecision.NOT_TAKEN` in `explainUnassignedShardAllocation`, nothing in `allocateUnassigned`), so
  the balancer places every unassigned Aspen shard on any eligible node under every decider, and no store listing is
  ever fetched. A restarted node therefore never has the gateway open a local Lucene index.
- The builder checks whether a declined snapshot-restore primary needs the size gate the gateway allocator applies
  (`FETCHING_SHARD_DATA` until `InternalSnapshotsInfoService` knows the shard's size), given that an Aspen restore
  uses no local disk; if the disk decider would otherwise misjudge it, the allocator defers as the gateway does, and
  the result is recorded.
- Elasticsearch raises a shard's primary term whenever a primary initializes from unassigned, so every placement in
  this stage (restart, crash, lost node, restore, reopen of a closed index) takes `write.lock` at once by lucene-aspen's
  token rule, fencing a live or dead previous holder, with no lease wait and no failed allocation.
- A lost primary is never force-allocated: while deciders refuse every node it stays unassigned (the OpenSearch
  plugin's documented trade-off, recorded in Design.md).
- **Fork change 4 (first part).** `IndexMetadataUpdater` asserts that a primary initialized without in-sync copies
  recovers from a snapshot or, for the allocator named `stateless`, from an existing store. A third-party allocator's
  `EXISTING_STORE` placement trips it under `-ea` (every test run). The fork generalises the check to an opt-in any
  existing-shards allocator can declare (shape the builder's call within the fork's rules: for example a default
  method on `ExistingShardsAllocator`, `false` by default, with `stateless`'s behaviour kept, or an allocator-name set
  `AllocationService` fills from the registered allocators). Stock behaviour is unchanged for every allocator that does
  not opt in; tested in Elasticsearch's own allocation tests, old path beside new; a commit of its own;
  `docs/ElasticsearchForkDesign.md` gains its section.
- `allocate_empty_primary` and `allocate_stale_primary` act on the Aspen index as on a local copy (empty discards the
  data, stale recovers it as it is), documented as in the OpenSearch plugin.

### Refusing moves: `AspenMoveDecider`

A plugin `AllocationDecider` (`createAllocationDeciders`) for `index.aspen.enabled` indices: `canRebalance` NO;
`canAllocate` NO for a shard that is started (a move target), no opinion for an unassigned one; `canRemain` YES, so an
exclude filter or a watermark never tries to move them; the explanation names stage 3 ("shards of index.aspen.enabled
indices cannot be moved until copy-free relocation"). The builder confirms which decider methods the desired-balance
allocator and reconciler consult for moves, rebalances and `_cluster/reroute` `move` commands, so all are refused and
initial allocation is not, and that the desired-balance computation does not loop on shards it cannot move.

### Deleting Aspen indexes

Ported from the OpenSearch plugin's `AspenIndexCleaner` and `AspenDeletions`, as built there (pending entries of index
UUID to shard count in custom metadata, `API_AND_GATEWAY`; the elected master adds deleted Aspen indices from
`ClusterChangedEvent.indicesDeleted` with the previous state's shard counts, deletes each shard's Aspen index on the
`generic` pool, unforced while `IndexInUse` until `leaseExpiry + 5 s`, then forced; backoff on other failures; a new
master processes every pending entry; an entry whose index is back in the state is dropped; idempotent tasks). The
Elasticsearch differences:

- Metadata is per project. The pending entries are a `Metadata.ProjectCustom` of each project, and the cleaner works
  over every project in the state (an index UUID identifies the Aspen indexes whatever its project). The builder
  checks the multi-project paths compile and behave in the single-project default, and records how far they are
  tested.
- The custom registers through `getNamedWriteables` and `getNamedXContent`, with a `TransportVersion` per
  Elasticsearch's rules for a plugin's wire format (builder's call how a plugin names its minimum version).
- The OpenSearch plugin's known gap stays and is recorded: a master that crashes after a deletion commits and before
  the task adding its entry commits leaks those Aspen indexes, unless the builder closes it.

### Stage 1's review checks

Each resolved with a test, and the outcome recorded in Design.md:

- **A closed index's `NoOpEngine` trims through the provider** without `AspenEngineFactory`'s fencing. The provider's
  `trimUnreferencedTranslog` (and any other provider entry point that writes the log) sets the directory's lock token
  to the shard's primary term (`EngineConfig.getPrimaryTermSupplier`) before writing, or writes nothing when there is
  nothing to trim; the builder picks and tests a closed Aspen index that trims and reopens with every document.
- **`StoreRecovery`'s empty store commits** (`store.createEmpty`) before `createEmptyTranslog` sets the lock token: the
  directory's token must already be the primary term when the first commit is written. The builder finds where the
  token is set first on that path (the directory factory knows the routing, and so the primary term) and makes the
  commit fenced; tested by a new primary whose term is above a still-live holder's.
- **The flush threshold** is capped by the local shard path's disk size (`totalDiskSpace`), which says nothing of
  Aspen's space. The builder determines whether the cap misbehaves for an Aspen shard (it only caps the threshold
  lower) and either records it as harmless or proposes a fork change in the stage's plan.

### No local shard folders

A test checks that an Aspen shard's path holds no `index/` and no `translog/` folder after create, index, flush,
restart and restore. If Elasticsearch's shard path code creates `translog/` regardless, the fork stops it for a
shard whose translog comes from a plugin provider (an opt-in like the rest), with its own commit and section.

### A real Aspen system: `scripts/check-plugin-aspen.sh`

Ported from the OpenSearch plugin's script: bootstrap a one-host Aspen system from `../aspen` on fixed free ports,
install the zip into copies of the fork's local distribution, start two nodes with `aspen.client.config` under their
config directories, then: create an Aspen index (two shards), index, search, check no local `index` or `translog`
folder; snapshot into a file system repository, restore under a new name, check it green, `aspen`, every document,
writable; delete both indices and wait for the cleaner's log line and for the pending entry to go; restart a node and
check its shards come back with every document. It fails on any `NotEntitledException` in either node's log, and
records which native libraries loaded. Entitlements are added only for violations it observes, each with its reason
(`CLAUDE.md`). It also records whether Elasticsearch's JVM-wide Netty settings (`io.netty.noUnsafe`,
`noKeySetOptimization`, `recycler.maxCapacityPerThread=0`) break or slow the Aspen client; if they break it, the fix
is the plugin's (its own Netty configuration where Netty allows it) and is recorded in Design.md, "Packaging".

### Testing (sbt, in-process cluster over the in-memory Aspen system)

- Settings: the provider's additions; each refusal, at creation and (replicas) on update; a template enabling Aspen
  alone; a plain index and a system index untouched.
- Create, index, refresh, search, get on several shards; an Aspen index per shard under its name; no local `index/`
  or `translog/` folder.
- Restart a node cleanly and after a simulated crash (the OpenSearch plugin's crash wrapper: lease renewal stopped,
  writes failing, nothing released on close): every acknowledged document back, no failed allocation, no lock wait.
- Lost primary: crash a node holding shards; they start on other nodes at once with every acknowledged document, take
  writes; the crashed node rejoins without a second primary.
- Moves refused: an exclude filter and a reroute `move` leave the shards where they are, with the decider's
  explanation; rebalancing never moves them.
- Close and reopen an Aspen index; its `NoOpEngine` trim (review check above).
- Snapshot; restore under a new name; restore over the closed index (same UUID, so the same Aspen indexes): every
  document of the snapshot, nothing after it.
- Delete: every shard's Aspen index deleted and the entry removed; with a shard unassigned; across a master failover;
  a non-Aspen index deleted alongside adds no entry. The cleaner's task handling in a unit suite, as
  `AspenIndexCleanerSuite`.
- The review checks' tests above.
- Fork: the generalised assertion in Elasticsearch's allocation tests; any `translog/` change in its shard tests.
- `sbt pluginZip`, `scripts/check-plugin-loads.sh` (no `aspen.client.config`: the node starts, the plugin loads) and
  `scripts/check-plugin-aspen.sh`.

## Documents

In the same change: `docs/Design.md`'s store, allocation, deletion, restart and operational-requirements sections
become implemented descriptions (settings and defaults, naming, the interim refusals, the review checks' outcomes,
known gaps and limitations); `docs/ElasticsearchForkDesign.md` gains the in-sync assertion change (and the `translog/`
change if made); `README.md`'s status; `Todo.txt` item 2 marked done, item 3 gaining "lift the replica and move
refusals" and "revisit the replica default".

## Left to the builder

Class names; where each validation runs; how the fork's assertion opt-in is shaped; how the test client is injected;
the snapshot-restore size gate; the closed-index trim fencing choice; how the empty-store commit gets its token;
whether the flush cap matters; closing the deletion gap or recording it; the multi-project test depth.
