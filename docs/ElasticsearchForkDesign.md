# The Elasticsearch fork: a reviewer's guide

This guide is for developers reviewing the changes to Elasticsearch that lucene-aspen-elasticsearch depends on. It
explains what each change does, why Elasticsearch needed it, and why it was built the way it was, including the
choices that are not obvious from the code and the trade-offs they involve.

- **The fork:** branch `lucene-on-aspen` of the checkout at `../elasticsearch`, on upstream `elastic/elasticsearch`
  main (9.7.0-SNAPSHOT). It is local until pushed to a public fork.
- **The whole changeset:** `git log main..lucene-on-aspen` in that checkout.
- **How the plugin uses it:** [Design.md](Design.md), whose "Elasticsearch fork" section is the short reference kept
  current with the code. This guide is the long form for reviewers.

Every commit message on the branch is written to stand on its own: it states the problem, the change, what stays the
same for everything else, and what the tests cover.

**Status:** twenty-one changes are implemented (sections 4 to 24), and all five stages of
`docs/superpowers/specs/2026-12-17-lucene-aspen-elasticsearch-design.md` are built. Two changes that spec planned for
stage 3 were not built (the last two rows of the map in section 3): one dropped, one not needed. Stage 4 (caches and
warming) needed no change: the primary's warming hooks into `InternalEngine`'s reference managers through
`getReferenceManager`, which is `protected final`, and the external manager refreshes the internal one on the same
thread; the cache's direct-memory check reads the JVM's `MaxDirectMemorySize` from the JDK (`HotSpotDiagnosticMXBean`),
as `JvmInfo` does, since `JvmInfo.Mem` has no getter for it. A getter there would be a reasonable upstream addition, but
nothing here needs it. Stage 5 (hot and warm tiers) needed no change either: a hot shard's local bytes reach
Elasticsearch's disk accounting through `ByteSizeDirectory` (the store stats and `ClusterInfo` read the directory's
`estimateSizeInBytes`), the serve-first-off wait sits in the plugin's own recovery actions, and the mirror's free-space
reads go through `Environment`. One gap a fork change could close is not closed: `ExpectedShardSizeEstimator` sizes a
shard moving from a warm node to a hot one by its source copy's local size, 0, never the data-set size (Design.md, "Hot
and warm tiers", "Local size").

## Contents

1. [Background: what the plugin needs from Elasticsearch](#1-background-what-the-plugin-needs-from-elasticsearch)
2. [Principles every change follows](#2-principles-every-change-follows)
3. [Map of the changeset](#3-map-of-the-changeset)
4. [MockNode without ESTestCase](#4-mocknode-without-estestcase)
5. [The translog provider](#5-the-translog-provider)
6. [The in-sync check for shared-store allocators](#6-the-in-sync-check-for-shared-store-allocators)
7. [Index settings a restore keeps](#7-index-settings-a-restore-keeps)
8. [The size alone for shard placement](#8-the-size-alone-for-shard-placement)
9. [Restored index metadata validators](#9-restored-index-metadata-validators)
10. [Per-index shard roles](#10-per-index-shard-roles)
11. [Realtime term vectors keyed on shard role](#11-realtime-term-vectors-keyed-on-shard-role)
12. [Segment reporting for engine subclasses](#12-segment-reporting-for-engine-subclasses)
13. [wait_for refresh reaching a searchable primary's search copies](#13-wait_for-refresh-reaching-a-searchable-primarys-search-copies)
14. [Copy-free relocation of a searchable primary](#14-copy-free-relocation-of-a-searchable-primary)
15. [A 5 s refresh default for shared-store allocators](#15-a-5-s-refresh-default-for-shared-store-allocators)
16. [No search warmers on an unsearchable copy](#16-no-search-warmers-on-an-unsearchable-copy)
17. [An election strategy named by a plugin](#17-an-election-strategy-named-by-a-plugin)
18. [How a failed cluster state commit surfaces](#18-how-a-failed-cluster-state-commit-surfaces)
19. [Cluster state writes open to plugins](#19-cluster-state-writes-open-to-plugins)
20. [Node metadata from a commit's user data](#20-node-metadata-from-a-commits-user-data)
21. [The metadata upgrade for a plugin's persisted state](#21-the-metadata-upgrade-for-a-plugins-persisted-state)
22. [Which nodes a candidate asks to join](#22-which-nodes-a-candidate-asks-to-join)
23. [Provider settings kept on failure indices](#23-provider-settings-kept-on-failure-indices)
24. [A failed load of the state after a later election](#24-a-failed-load-of-the-state-after-a-later-election)
25. [New public API at a glance](#25-new-public-api-at-a-glance)
26. [Compatibility](#26-compatibility)
27. [Reviewing tips](#27-reviewing-tips)

## 1. Background: what the plugin needs from Elasticsearch

The plugin stores each shard's Lucene index and translog in [Aspen](https://github.com/aspen-ddp/aspen), a distributed
transactional object store, through [lucene-aspen](https://github.com/aspen-ddp/lucene-aspen). lucene-aspen gives every
index one fenced writer, any number of readers on any hosts that see each refresh of that writer, and a durable, fenced
operation log. With it, a shard's data exists once, in Aspen, and every copy of the shard opens that one index in
place.

Elasticsearch already has most of what that needs, built for its stateless mode: shard roles that keep search-only
replicas out of the write path, refresh notifications to them, copy-free recovery and primary relocation driven by a
plugin's actions, per-index choice of the allocator for existing shards, and directories that report a local size
apart from their data-set size. Those hooks are open to any plugin. What they assume, and this fork generalises:

1. **Roles are cluster-wide.** One plugin's strategy gives every index, system indices included, the same roles, so a
   plugin cannot keep one index in Aspen and the rest local.
2. **A stateless primary does not search.** Copy-free primary relocation is chosen for a primary that is not
   searchable, so a plugin cannot keep a searchable primary and relocate it without copying.
   [Section 14](#14-copy-free-relocation-of-a-searchable-primary) is the change that lifts this.
3. **The translog is local files.** `InternalEngine` writes the concrete, file-based `Translog`, and shard-level code
   reads and creates translog files outside the engine. Stateless keeps local scratch files and replicates them; a
   store that must never need a local file to recover, and must not write every operation twice, needs the translog
   to be pluggable.
4. **A few checks name stateless.** An assertion accepts an in-sync reset only for the allocator named `stateless`;
   realtime term vectors on search replicas are routed to the primary only in stateless mode; only `stateless` indices
   get the 5 s refresh default that a shared store wants.
5. **Cluster state is stored on local disks.** Elasticsearch already lets a plugin supply the persisted state, the
   service that writes it and the election strategy, which is how stateless mode keeps cluster state in an object
   store. But a plugin can select its strategy only through a setting the voting-only plugin also sets, a failed
   commit stops the node, the incremental write is closed to other packages, a state the plugin loads itself skips
   the version check and the metadata upgrade, a candidate that needs no votes but its own still asks every node it
   discovers to join it, and when a node's elections overlap, the failed load of the state for the earlier one makes it
   stand down from the later one, which it has won. Sections 17 to 22 and 24 lift these. The plugin's side is its opt-in
   mode `aspen.cluster_state.enabled` (Design.md, "Cluster state in Aspen").
6. **A failure store has a fixed list of settings.** A plugin chooses an index's store through an index setting
   provider, but on a data stream's failure index Elasticsearch drops the provider's settings unless they are in that
   list, so the index silently stays on local disk.
   [Section 23](#23-provider-settings-kept-on-failure-indices) is the change that lifts this.

Nothing in the fork mentions Aspen. Any store that can give several nodes one fenced index could use the same
extension points.

## 2. Principles every change follows

- **Opt-in, and identical behaviour otherwise.** Every behavioural change is keyed on something only a plugin turns on
  (a plugin's translog provider, its per-index role choice, a per-index declaration), and the tests check the old path
  next to the new one.
- **Generalise what exists.** Where Elasticsearch already has a hook for stateless, the change widens it rather than
  adding a parallel one. This keeps the diff small and makes it read as Elasticsearch's own code.
- **Refuse what is not defined.** Combinations whose meaning was not worked out fail clearly, at index creation where
  possible, rather than half-working.
- **Upstream standards.** Javadoc on new API (Elasticsearch has no experimental-API annotation, so the javadoc says
  the API may change), spotless formatting, tests in Elasticsearch's own suites, transport-version gating for any wire
  change, and the commit conventions of its `AGENTS.md`.

## 3. Map of the changeset

| Area | Status | Main classes |
|---|---|---|
| [MockNode without ESTestCase](#4-mocknode-without-estestcase) | implemented (`Let MockNode start without ESTestCase`) | `MockNode` (test framework) |
| [Translog provider](#5-the-translog-provider) | implemented (eight commits, stage 1) | `EngineTranslog`, `TranslogProvider`, `LocalTranslogProvider`, `EnginePlugin`, `EngineConfig`, `InternalEngine`, `Translog`, `Store`, `IndexShard`, `StoreRecovery`, `RecoveryTarget`, `ReadOnlyEngine`, `NoOpEngine`, `IndicesService` |
| [In-sync check for shared-store allocators](#6-the-in-sync-check-for-shared-store-allocators) | implemented (`Accept shared-store primaries in in-sync check`, stage 2) | `IndexMetadataUpdater` |
| [Index settings a restore keeps](#7-index-settings-a-restore-keeps) | implemented (`Add UnmodifiableOnRestore index setting property`, stage 2) | `Setting.Property`, `RestoreService` |
| [The size alone for shard placement](#8-the-size-alone-for-shard-placement) | implemented (`Skip data set size in average shard size`, stage 3) | `Store`, `IndexService` |
| [Restored index metadata validators](#9-restored-index-metadata-validators) | implemented (`Let plugins validate restored index metadata`, stage 3) | `RestoredIndexMetadataValidator`, `ClusterPlugin`, `RestoreService`, `NodeConstruction` |
| [Realtime term vectors keyed on shard role](#11-realtime-term-vectors-keyed-on-shard-role) | implemented (`Key realtime term vectors on shard role`, stage 3) | `TransportTermVectorsAction` |
| [Segment reporting for engine subclasses](#12-segment-reporting-for-engine-subclasses) | implemented (`Let engine subclasses report segments`, stage 3) | `Engine` |
| [Realtime multi term vectors keyed on shard role](#11-realtime-term-vectors-keyed-on-shard-role) | implemented (`Key realtime multi term vectors on role`, stage 3) | `TransportShardMultiTermsVectorAction` |
| [wait_for refresh reaching a searchable primary's search copies](#13-wait_for-refresh-reaching-a-searchable-primarys-search-copies) | implemented (`Refresh search copies after wait_for writes`, stage 3) | `PostWriteRefresh` |
| [Per-index shard roles](#10-per-index-shard-roles) | implemented (`Let role strategies see index metadata`, stage 3) | `ShardRoutingRoleStrategy`, `IndexRoutingTable`, `RoutingTable`, `AllocationService`, `MetadataUpdateSettingsService` |
| [Copy-free relocation of a searchable primary](#14-copy-free-relocation-of-a-searchable-primary) | implemented (`Relocate shared-store primaries copy-free`, stage 3) | `IndexStorePlugin.DirectoryFactory`, `Store`, `IndexService`, `PeerRecoveryTargetService` |
| [A 5 s refresh default for shared-store allocators](#15-a-5-s-refresh-default-for-shared-store-allocators) | implemented (`Default 5s refresh for shared-store allocators`) | `IndexSettings` |
| [No search warmers on an unsearchable copy](#16-no-search-warmers-on-an-unsearchable-copy) | implemented (`Skip search warmers on unsearchable shards`) | `IndexWarmer` |
| [An election strategy named by a plugin](#17-an-election-strategy-named-by-a-plugin) | implemented (`Let a plugin name the election strategy`) | `ClusterCoordinationPlugin`, `DiscoveryModule` |
| [How a failed cluster state commit surfaces](#18-how-a-failed-cluster-state-commit-surfaces) | implemented (`Let a service choose how a failed commit surfaces`) | `PersistedClusterStateService` |
| [Cluster state writes open to plugins](#19-cluster-state-writes-open-to-plugins) | implemented (`Open cluster state writes to plugin services`) | `PersistedClusterStateService` |
| [Node metadata from a commit's user data](#20-node-metadata-from-a-commits-user-data) | implemented (`Read node metadata from commit user data`) | `PersistedClusterStateService` |
| [The metadata upgrade for a plugin's persisted state](#21-the-metadata-upgrade-for-a-plugins-persisted-state) | implemented (`Let plugins upgrade the metadata they load`) | `ClusterCoordinationPlugin`, `GatewayMetaState`, `Plugin` (javadoc) |
| [Which nodes a candidate asks to join](#22-which-nodes-a-candidate-asks-to-join) | implemented (`Let election strategies choose whom to ask`) | `ElectionStrategy`, `Coordinator` |
| [Provider settings kept on failure indices](#23-provider-settings-kept-on-failure-indices) | implemented (`Let providers keep failure index settings`) | `IndexSettingProvider`, `IndexSettingProviders`, `MetadataCreateIndexService`, `DataStreamFailureStoreDefinition` |
| [A failed load of the state after a later election](#24-a-failed-load-of-the-state-after-a-later-election) | implemented (`Keep a master whose earlier load fails`) | `Coordinator` |
| Search replicas kept serving during primary loss | not built: dropped (Design.md, "Failures with replicas"; `Backlog.txt` item 1) | `RoutingNodes` |
| Non-blocking engine reset | not built: not needed (an aborted hand-off fails the shard) | `IndexShard` |

## 4. MockNode without ESTestCase

**Commit:** `Let MockNode start without ESTestCase` (test framework only).

### The problem

The plugin is written in Scala and tested with ScalaTest, outside Elasticsearch's randomized runner: with the runner
on the classpath, Elasticsearch's `Randomness` fails on every thread an in-process node starts. Its tests start nodes
with the test framework's `MockNode`, as Elasticsearch's own tests do. `MockNode` always computed a default transport
port range with `ESTestCase.getPortRange()`, even when the settings set `transport.port`, which then overrode it.
Calling it loads `ESTestCase`, whose static initialization expects the randomized runner and Lucene's test framework,
so `MockNode` could not be constructed outside `ESTestCase` at all.

### The change

`MockNode` asks for the default range only when the settings give no transport port.

### Why it is built this way

- **The smallest change that removes the dependency.** The alternatives were copying `MockNode`'s private service
  provider into the plugin's tests, or reaching it by reflection; both tie the plugin to internals that change, which
  the project does not do.
- **No behaviour change.** The resulting settings are the same in every case: a set port overrode the default before,
  and still does. `ESTestCase` subclasses, which always have it loaded, see no difference.

### Tests

`MockNodeTests` checks both cases: a node whose settings set `transport.port` keeps it, and a node with none gets the
test port range. That `ESTestCase` stays unloaded can only be seen from outside `ESTestCase`: this project's
`TestCluster`, which starts its nodes this way, is that check.

## 5. The translog provider

**Commits**, in order:

1. `Extract EngineTranslog from Translog` (`69448ea09409`)
2. `Add TranslogProvider to EnginePlugin` (`579d9a1f9e9d`)
3. `Route shard translog calls through provider` (`c744a25cc6d9`)
4. `Refuse plugin translog where undefined` (`3c164485a7f3`)
5. `Mark the translog provider API as new` (`069c7638d79d`)
6. `Wrap a long EngineTranslog javadoc line` (`12d9b58a8d53`)
7. `Test translog provider refusal on index creation` (`1a8ba07f8b6a`)
8. `Scope EngineTranslog generations to one translog` (`d33532df3d08`)

### The problem

A shard's translog is local files. `InternalEngine` holds the concrete `Translog` and builds it itself. Outside the
engine, shard-level code reads and writes those files directly:
- `IndexShard.readGlobalCheckpointForRecovery` reads the checkpoint file;
- `StoreRecovery` and `RecoveryTarget` create an empty translog when a store is created or bootstrapped;
- `ReadOnlyEngine` and `NoOpEngine` open a `Translog` to read its stats or trim it;
- `Store.trimUnsafeCommits` reads the global checkpoint from a path.

A plugin whose store must never need a local file to recover, and must not write every operation twice, has nowhere
to put the translog. Stateless mode keeps local files and replicates them, which needs neither change.

### The change

- **`EngineTranslog`** is the interface of the roughly twenty methods `InternalEngine` uses of `Translog`. `Translog`
  implements it unchanged. Its new method, `totalDiskSpace()`, replaces the engine reading the file store of
  `location()`: the engine caps its flush threshold at a fraction of that space. `InternalEngine`'s field,
  `getTranslog()` and the protected hooks `commitIndexWriter` and `newIndexDeletionPolicy` now take the interface. The
  hooks' overrides change their parameter type, including stateless's `IndexEngine`, which only passes the translog
  on to `super`.
- **`TranslogProvider`** has five operations: open the engine's translog, read its global checkpoint, create an empty
  one, and read stats from or trim a translog no engine writes. `ShardTranslogContext` (shard id, index settings,
  translog config, store) is what a provider gets when there is no engine. `LocalTranslogProvider.INSTANCE` holds the
  code moved from the call sites.
- **Resolution:** `EnginePlugin.getTranslogProvider(IndexSettings)` defaults to empty. `IndicesService` resolves it
  per index next to the engine factory, and two plugins supplying one is an error. `IndexModule`, `IndexService` and
  `IndexShard` carry it, and `EngineConfig.getTranslogProvider()` exposes it; the builder defaults it to the local
  provider. Unlike the engine factory, a closed index keeps its provider, because its `NoOpEngine` still trims through
  it.
- **Call sites:** every place listed under the problem goes through the shard's provider. `Store.trimUnsafeCommits`
  gains a form that takes a function from translog UUID to global checkpoint; the `Path` form is deprecated and
  delegates to it. The `Translog.deleteAll` calls on the paths for shards without a translog are unchanged.
- **Refusals:** a plugin provider is refused, with `IllegalArgumentException` at index creation, on a stateless node,
  and for an index whose shards have no translog (a searchable snapshot, or an index below the minimum compatible
  version). `TranslogConfig.hasTranslog(IndexSettings)` exposes the rule so it can be checked before a shard exists.

### Why it is built this way

- **The interface InternalEngine already uses.** OpenSearch put a `TranslogManager` between the engine and the
  translog, which moved recovery and flush decisions out of the engine. Elasticsearch has no such layer. Adding one
  would rewrite a large part of `InternalEngine`. Naming the methods it already calls changes no engine logic, and
  `Translog` needs no new behaviour apart from `totalDiskSpace()`.
- **Opaque locations.** The engine compares `Translog.Location`s (the sync processor keeps the greatest) and reads
  their generation for flush decisions; it never interprets their offset. A plugin can therefore keep any ordered
  position in `translogLocation`.
- **Resolved like the engine factory.** That is how a plugin already picks per-index engine behaviour, and how the
  engine factory is carried to the shard. Putting the provider on `EngineConfig` lets an engine factory, the engine
  and the read-only engines all reach it the same way.
- **A function for `trimUnsafeCommits`.** The store needs the checkpoint, not the path. Passing the provider's reader
  keeps `Store` free of the translog abstraction.
- **Refuse, do not guess.** In stateless mode the translog is already in the object store, and a shard without a
  translog never writes one. A plugin's translog has no defined meaning there.

### Tests

- `TranslogTests.testTotalDiskSpaceIsTheTranslogFileStore`.
- `IndicesServiceTests`: `testGetTranslogProvider` (the local provider without a plugin, a plugin's when it supplies
  one), `testConflictingTranslogProviders`, `testTranslogProviderRefusedOnStatelessNode`,
  `testTranslogProviderRefusedWithoutTranslog`, and `testTranslogProviderRefusedOnIndexCreation` (creating an index
  runs the refusal).
- `InternalEngineTests.testOpensTranslogThroughProvider`: the engine reads the checkpoint and opens the translog only
  through the provider on its config.
- `StoreTests.testTrimUnsafeCommitsTakesCheckpointFunction`.
- `IndexShardTests.testStoreRecoveryCreatesTranslogThroughProvider` and
  `testPeerRecoveryBootstrapsTranslogThroughProvider`, `ReadOnlyEngineTests.testTranslogStatsThroughProvider`,
  `NoOpEngineTests.testTrimUnreferencedTranslogThroughProvider`.
- These tests use `RecordingTranslogProvider` (test framework), which wraps the local provider and records each call
  with its translog UUID. `IndexShardTestCase` has a `translogProvider` field for the shards a test creates.
- Every existing server, test framework and stateless test runs unchanged on the local provider.

## 6. The in-sync check for shared-store allocators

### The problem

When a primary is initialized with an allocation id outside the shard's in-sync set, `IndexMetadataUpdater` treats it
as a forced allocation and asserts that it recovers either from a snapshot or, for an index whose
`index.allocation.existing_shards_allocator` is `stateless`, from an existing store. An allocator for stores shared
between nodes places a lost primary on any node, with a fresh allocation id, and its recovery opens the one shared
copy (`EXISTING_STORE`). The plugin's `aspen` allocator does exactly that, and under `-ea` (every test run) the
assertion fails on the first lost or restarted primary.

### The change

The assertion's helper is keyed on the allocator kind instead of a name: an existing-store recovery is accepted when
the index's existing-shards allocator is anything but the gateway allocator (`GatewayAllocator.ALLOCATOR_NAME`). The
in-sync set then becomes the new allocation id, as it already did for `stateless`.

### Why it is built this way

Only the gateway allocator promises to start an existing-store primary on an in-sync copy (it fetches the nodes' shard
listings and picks one). Any other allocator decides by its own rules, which for a shared store include starting the
primary anywhere. A declaration on `ExistingShardsAllocator` would have to be threaded from `AllocationService` into
`MutableRoutingAllocation`'s updater for an assertion alone; the allocator setting is already on the index metadata the
updater reads, and it is private, so only a plugin (or Elasticsearch) sets it. The hard-coded `stateless` name leaves
server code.

### Compatibility

Only assertion behaviour changes, and only for indices on a non-gateway allocator: `stateless` keeps the behaviour it
had; searchable snapshots' allocator, whose primaries recover from snapshots, is now also accepted for an existing-store
reset that the assertion would have failed before. Indices on the gateway allocator are checked exactly as before.

### Tests

`IndexMetadataUpdaterTests.testExistingStorePrimaryWithFreshAllocationIdAcceptedForNonGatewayAllocator` (an
allocator named `test_shared`: the fresh id becomes the in-sync set) and
`testExistingStorePrimaryWithFreshAllocationIdStillAssertsForGatewayAllocator` (the gateway allocator still trips the
assertion). The allocation test package runs unchanged.

## 7. Index settings a restore keeps

### The problem

A restore request may change index settings (`index_settings`) and remove them (`ignore_index_settings`).
`RestoreService` refuses this for a fixed list of core settings that describe how the index's data is laid out (the
number of shards, the index mode, index sorting and others), but a plugin has no way to add its own. The plugin's
`index.aspen.enabled` decides where an index's data lives: restoring an Aspen index's snapshot with it set to `false`,
or a plain index's with it set to `true`, creates an index whose settings disagree with its store, which every shard
then fails to open (the plugin's settings check runs only when a shard is created; a restore runs no plugin hook, and
settings validators are not an answer, as `IndexMetadataVerifier` archives settings that fail validation on restore
instead of refusing them).

### The change

A new property, `Setting.Property.UnmodifiableOnRestore`, for index-scoped settings (`Setting` refuses it on any other).
`RestoreService.updateIndexSettings` refuses to change or remove a setting with it, as it refuses the core list: a
restore whose `index_settings` names it fails `cannot modify setting [...] on restore`, one whose
`ignore_index_settings` names it fails `cannot remove setting [...] on restore`, and a wildcard in
`ignore_index_settings` leaves it in place. The settings are looked up in the node's `IndexScopedSettings`
(`IndicesService.getIndexScopedSettings`), which holds the plugins' settings.

### Why it is built this way

It is the core list's rule, opened to any setting through the property, as `NotCopyableOnResize` opens resize's rule.
OpenSearch has a property of the same name with the same meaning. A plugin setting a value the snapshot does not have is
refused too (the plain index's case), since the setting's absence is as much the snapshot's value as its presence.

### Compatibility

No existing setting has the property, so restores behave exactly as before until a plugin marks one.
`updateIndexSettings` becomes package-private and takes the `IndexScopedSettings`, for its tests.

### Tests

`RestoreServiceTests`: `testUnmodifiableOnRestoreSettingCannotBeChanged`, `...CannotBeAdded`, `...CannotBeRemoved`
(including a wildcard that keeps it) and `testOtherIndexSettingsCanBeChangedAndRemoved`, over an `IndexScopedSettings`
with two test settings; `SettingTests.testRejectNonIndexScopedUnmodifiableOnRestoreSetting`. The plugin's
`AspenSnapshotSuite` restores with `index.aspen.enabled` flipped both ways and removed: all refused, no index made.

## 8. The size alone for shard placement

### The problem

When a node creates a shard with no data path yet, `IndexService.createShard`, on the cluster applier thread, picks one
from the average size of the index's other shards on the node. It took each size from `Store.stats`, which also
estimates each store's data-set size. For an Aspen shard that estimate lists the shard's files and reads their lengths
from Aspen, so every new Aspen shard made the applier wait on Aspen once per Aspen shard of its index already on the
node: work the applier must never wait for (a node applying a cluster state for longer than
`cluster.follower_lag.timeout` is removed from the cluster), for a value the caller discards.

### The change

`Store.estimateSizeInBytes()`: the store's size as `stats` reports it before any local size adjustment, without the
data-set size. `IndexService.getAvgShardSizeInBytes` uses it.

### Why it is built this way

The value the placement uses is unchanged (`stats(0L, identity()).sizeInBytes()` is exactly the directory's size);
only the unused data-set estimate goes. `ByteSizeDirectory` already lets a store report its data-set size separately,
for stores whose data lives elsewhere (searchable snapshots, stateless); this makes the one caller on the applier
thread that wants only the size ask for only the size.

### Compatibility

No behaviour changes: the same size is read. Directories whose data-set estimate is cheap see no difference.

### Tests

`StoreTests.testEstimateSizeInBytesDoesNotEstimateTheDataSetSize`: a `ByteSizeDirectory` whose data-set estimate
throws; `estimateSizeInBytes` returns its size, and fails once the store is closed. The plugin's `AspenApplierSuite`
records every Aspen call made on an applier thread; before this change it recorded `listAll` and `fileLength` from
`IndexService.getAvgShardSizeInBytes`, and now none.

## 9. Restored index metadata validators

### The problem

A restore may change index settings (`index_settings`) and remove them (`ignore_index_settings`). Some settings decide
how a plugin stores an index: an Aspen index restored with `index.store.type` changed or removed is created, and then
every shard fails, since its data is in Aspen and its store type now says otherwise; the user gets a red index instead
of an error. `UnmodifiableOnRestore` (section 7) cannot help: `index.store.type` is a core setting, legitimately changed
on restore for other indices, and the rule is about one combination (an Aspen index's store type), not one setting. No
plugin code runs on a restore before the index is created. `IndexMetadataRestoreTransformer` does not fit either: it is
a single service provider (one per node, so not for any plugin), and it runs on the snapshot's metadata before the
request's settings are applied, so it cannot see the change.

### The change

`RestoredIndexMetadataValidator`, a functional interface: `validate(Snapshot, IndexMetadata snapshotIndexMetadata,
IndexMetadata restoredIndexMetadata)` throws to refuse. `ClusterPlugin.getRestoredIndexMetadataValidators()` (default
empty) supplies them; `NodeConstruction` collects every plugin's and passes them to `RestoreService`, which calls each
for every index in the restore's cluster state update, after `updateIndexSettings` and `verifyIndexMetadata`, before
any index is put. A `SnapshotRestoreException` from a validator is passed on as it is; any other exception becomes
`cannot restore index [<name>]: <message>`. One refusal fails the whole restore, and the cluster state is unchanged.

### Why it is built this way

It follows `RepositoryPlugin.addPreRestoreVersionCheck`, the other per-plugin restore check, and `ClusterPlugin`'s
collections of listeners from every plugin. Running after verification means a validator sees exactly the metadata that
would be restored. Running inside the cluster state update, like the existing checks there, means a refusal needs no
undo.

### Compatibility

With no plugin supplying a validator, restores behave as before. `RestoreService`'s constructor gains a last parameter
(the validators); its callers in this repository (`NodeConstruction` and two test helpers) pass it.

### Tests

`RestoreServiceTests`: `testValidateRestoredIndexMetadataWithoutValidators`, `...Accepting` (the validator sees the
snapshot's metadata and the restored one with the changed setting), `...Refusing` (the message names the index and the
reason; a validator's own `SnapshotRestoreException` passes as is). `RestoredIndexMetadataValidatorIT`: a test plugin
locking a setting refuses a restore changing it, creating no index; refuses a two-index restore whose second index
passes the check, creating neither, then accepts that index alone with the same request; and accepts a restore keeping
the setting. The plugin's `AspenSnapshotSuite` refuses an Aspen index's restore
with `index.store.type` changed or removed, and accepts a plain index's store type change.

## 10. Per-index shard roles

### The problem

A shard copy's role (`ShardRouting.Role`: `DEFAULT`, `INDEX_ONLY` or `SEARCH_ONLY`) is chosen by the node's
`ShardRoutingRoleStrategy`, which a `ClusterPlugin` may supply, at most one per cluster. The strategy is asked only
for a copy number (`newEmptyRole(int)`, `newRestoredRole(int)`) or nothing at all (`newReplicaRole()`), so it gives
every index the same roles. That suits stateless Elasticsearch, where every index stores its data once and every
replica is a search-only copy. It does not suit a plugin that stores only some indices once: an Aspen index's replicas
must be `SEARCH_ONLY` copies reading the primary's data in place, while every other index in the same cluster keeps
ordinary `DEFAULT` copies that hold their own data and can become primaries. The strategy cannot tell the two apart.

### The change

`ShardRoutingRoleStrategy` gains three default methods taking the index's `IndexMetadata`: `newEmptyRole(int,
IndexMetadata)`, `newReplicaRole(IndexMetadata)` and `newRestoredRole(int, IndexMetadata)`, each delegating to the
method without it. Every call site that creates a copy of a known index now calls the new form:
`IndexRoutingTable.Builder` for new, recovered, reopened, dangling and restored indices (`initializeEmpty` and
`initializeAsRestore`), and `RoutingTable.Builder.updateNumberOfReplicas` for replicas added by a replica count change.
That method gains an overload taking `Function<String, IndexMetadata>` (an index's metadata by name, as it was before
the change, so its number of replicas is still the old count, as the javadoc of the overload and of
`newReplicaRole(IndexMetadata)` says); its two callers pass the project's `index` lookup:
`MetadataUpdateSettingsService` (the update-settings API) and `AllocationService` (auto-expanded replicas and its own
`updateNumberOfReplicas`). The overloads without the lookup stay, deprecated, and give new replicas `newReplicaRole()`,
as before. `ClusterModule` still accepts at most one plugin strategy.

### Why it is built this way

The strategy is already the one place roles are chosen, and stateless's plugin already supplies it; giving it the
index is the smallest generalisation, and leaves the decision (which indices are special) with the plugin. Default
methods delegating to today's methods mean no existing strategy changes. The overloads' javadoc states the contract a
strategy that overrides them must keep: for an index it does not single out, the two forms answer alike, since a
caller that does not know the index (stateless's resharding, in x-pack, which this change leaves alone) still uses the
plain form. The replica count update takes a lookup rather than the `ProjectMetadata` so that its callers, which hold
the metadata in different forms, pass whatever they have; a lookup returning `null` falls back to the plain form.

### Compatibility

A strategy that does not override the new methods gets exactly the roles it gave before, from the same calls: the
defaults call the old methods, once per copy as before. The deprecated `updateNumberOfReplicas` overloads behave as
before. No wire format or cluster state changes.

### Tests

`IndexRoutingTableTests`: with a strategy giving the index `special` `SEARCH_ONLY` replicas and delegating otherwise,
`testRolesComeFromIndexMetadataForNewIndex` (`initializeAsNew`: `special` gets a `DEFAULT` primary and two
`SEARCH_ONLY` replicas, `plain` all `DEFAULT`) and `testRolesComeFromIndexMetadataForRestore` (the same through
`initializeAsNewRestore`, both for a shard restored from the snapshot and one restored as new).
`RoutingTableTests.testUpdateNumberOfReplicasUsesIndexMetadata`: raising `special` and `plain` from 0 to 2 replicas
gives `special` `SEARCH_ONLY` replicas and `plain` `DEFAULT` ones. `PerIndexShardRoleIT`: a test plugin supplying that
strategy, two nodes, `special` and `plain` created with one replica (replica allocation disabled, so only the roles
are checked); the routing table shows the roles above, and again after the update-settings API raises both to two
replicas. `ShardRoutingRoleIT` passes unchanged.

## 11. Realtime term vectors keyed on shard role

### The problem

A realtime term-vectors request reads the document as of now, not as of the last refresh. `TransportTermVectorsAction`
does that locally, except in stateless mode: a search shard has no translog and an unrefreshed index, so it first sends
`EnsureDocsSearchableAction` through the primary, which makes the document searchable, and then reads it. The branch is
taken on `DiscoveryNode.isStateless(settings)`, a property of the node. A `SEARCH_ONLY` copy on a non-stateless node
(an Aspen index's replica) is in the same position as a stateless search shard, yet it reads locally and may miss a
document the primary has accepted and not yet refreshed.

### The change

The branch is decided by `mustEnsureDocsSearchable(ShardRouting, boolean stateless)`, package-private and static: true
in stateless mode, and on any node for a copy whose routing entry is not `isPromotableToPrimary()`. A promotable copy
outside stateless mode still reads locally. `TransportShardMultiTermsVectorAction` (`_mtermvectors`) makes the same
decision through the same method.

The request to the primary is an `EnsureDocsSearchableAction`, whose handler Elasticsearch registers only in stateless
mode (x-pack's stateless plugin). Outside it, a plugin that gives an index unpromotable copies must register a handler
for that action: the Aspen plugin does, with its search replicas (`TransportAspenEnsureDocsSearchableAction`, which
runs Elasticsearch's shard refresh for the request's shard, so the primary publishes and every search copy shows it).
Without one, a realtime request on such a copy fails for want of a handler.

### Why it is built this way

What the branch needs is a copy that cannot serve the document itself, which is the role, not the node. A copy that
cannot be promoted has no translog to read from, in stateless mode or not. The stateless flag stays in the condition, so
nothing changes in stateless mode (where the unpromotable copies are the search shards the branch exists for). The
decision is a static method so a unit test observes it directly; the action's own paths need a started shard and a
client.

### Compatibility

Indices whose copies are all promotable, which is every index without `SEARCH_ONLY` roles, behave as before on a
non-stateless node, and stateless mode is untouched. A non-stateless cluster that has unpromotable copies must have a
plugin handler for `EnsureDocsSearchableAction` (the Aspen plugin registers one); without one, realtime term vectors
on those copies fail. No wire format change.

### Tests

`TransportTermVectorsActionTests`: `testRealtimeOnUnpromotableShardGoesThroughPrimaryWithoutStateless`,
`testRealtimeOnPromotableShardStaysLocal` (primary and `DEFAULT` replica) and `testStatelessModeIsUnchanged`. The
multi action shares the method, so its decision is covered by these. End to end, outside stateless mode,
`ShardRoutingRoleIT.testRealtimeTermVectorsOnUnpromotableShardEnsureDocsSearchable`: its test plugin registers a
recording `EnsureDocsSearchableAction` handler, and realtime `_termvectors` and `_mtermvectors` requests, which can
only read a `SEARCH_ONLY` copy there, each send one request from that copy's node, for the document's shard and id;
requests that are not realtime send none.

## 12. Segment reporting for engine subclasses

### The problem

`Engine.getSegmentInfo(SegmentInfos)` and `getSegmentInfo(SegmentInfos, boolean, boolean)` build the `Segment[]` that
the segments and stats APIs report, from the searcher and a last commit. They are package-private, so an engine in a
plugin, which has its own commit information, cannot call them and would have to reimplement them.

### The change

Both overloads become `protected final`, with javadoc. Parameters and behaviour are unchanged.

### Why it is built this way

`InternalEngine` and `ReadOnlyEngine` call them from the same package; subclasses elsewhere need the same logic, and
`final` keeps it from being overridden into something the callers do not expect.

### Compatibility

Visibility only; no behaviour changes.

### Tests

None of their own: the existing segments tests (`EngineTests`, the segments API tests) exercise the methods.

## 13. wait_for refresh reaching a searchable primary's search copies

### The problem

A write with `refresh=wait_for` waits on the primary's refresh listener and then, in `PostWriteRefresh`, tells the
unpromotable copies (search-only replicas) to refresh so the write is visible there too. That second step ran only
when the primary was not searchable, as in stateless mode, where the primary has no reader of its own. With a role
strategy that gives an index a searchable `DEFAULT` primary and `SEARCH_ONLY` replicas, the primary's refresh made the
write visible locally but the replicas were never told, so a `wait_for` write could return before searches on them
could see it. (`refresh=true` already notified them.)

### The change

In the `WAIT_UNTIL` branch, a searchable primary whose replication group has unpromotable shards now sends the
unpromotable refresh request once its refresh listener has fired, using the generation of the commit its current
reader is open on (taken from an acquired searcher, as the `IMMEDIATE` path gets it from its refresh result). A
non-searchable primary keeps its flush-listener path; a searchable primary with no unpromotable shards, or a write with
no translog location, completes as before.

The check runs inside the refresh listener for every index, and that listener also fires, with `false`, when the shard
closes, by which time `getReplicationGroup()` throws `IndexShardClosedException`. A shard that cannot report its
replication group is therefore taken to have no unpromotable copies, and the write completes with `false` as it did
before the change; were the exception left to escape, `RefreshListeners` would log it and the write would never
complete. A failure while building the request for the copies (the shard closing in between) fails the write's
listener.

### Why it is built this way

The primary has already refreshed, so no flush need be awaited as in the non-searchable path; the reader's commit
generation is what the copies must reach. The branch is keyed on the replication group's contents rather than on a
setting, so it fires only where unpromotable copies exist.

### Compatibility

Clusters whose searchable primaries have no unpromotable copies (every ordinary index) take the old path. Stateless
mode is unchanged. No wire format change.

### Tests

`PostWriteRefreshTests`: `testWaitUntilRefreshesUnpromotablesOfSearchablePrimary` (the request sent carries the
primary's operation term and its reader's commit generation), `testWaitUntilWithoutUnpromotablesSendsNothing`,
`testWaitUntilCompletesWhenShardClosesWhilePending` (a shard closed under a pending `wait_for` completes it with
`false`) and `testWaitUntilWithNullLocationAndUnpromotablesSendsNothing`; the non-searchable-primary test
(`testPrimaryWithUnpromotables`) is unchanged.

## 14. Copy-free relocation of a searchable primary

### The problem

`PeerRecoveryTargetService` sends a primary relocation to `StatelessPrimaryRelocationAction` only when the target copy
is not searchable (`routingEntry().isSearchable() == false && recoveryState.getPrimary()`). An Aspen primary is a
searchable `DEFAULT` copy, so its relocation would be a peer recovery that copies files, though every copy of an
Aspen shard opens the one index in Aspen and there is nothing to copy.

### The change

`IndexStorePlugin.DirectoryFactory` gains `default boolean sharesStoreAcrossCopies()`, false unless a plugin overrides
it. `IndexService` passes the answer from the index's directory factory to the shard's `Store`, through a new
constructor overload; `Store#sharesStoreAcrossCopies()` reports it. A primary relocation now goes to
`StatelessPrimaryRelocationAction` when the copy is not searchable (as before) or its store declares that it is
shared. Declaring it commits the plugin to handling that action, and a relocation target finds the source's data in
its store.

### Why it is built this way

Only the plugin that owns a store type can know that its copies share one store, so the declaration lives on the
factory: no user-visible setting or index metadata appears. The store carries it because `PeerRecoveryTargetService`
already holds the shard and its store; `IndexService.getDirectoryFactory()` is package-private. Existing `Store`
constructors pass false, so no other caller changes.

### Compatibility

False by default, so every existing store type and stateless mode behave exactly as before. Nothing is serialized, so
there is no transport version.

### Tests

`SharedStorePrimaryRelocationIT`: `testSharedStorePrimaryRelocationReachesAction` (a test plugin's store type declares
a shared store and its handler for the action counts the call, records the target's recovery state and fails the
recovery; the move reaches the handler as a peer recovery that has copied no file, the primary stays on its node, and
no peer recovery of the index copies a file) and `testDefaultStoreRelocatesByPeerRecovery` (the same index on
`fs` relocates by peer recovery, copying files, and never reaches the handler).

## 15. A 5 s refresh default for shared-store allocators

### The problem

`index.refresh_interval` defaults to 1 s, and to 5 s (`STATELESS_DEFAULT_REFRESH_INTERVAL`) only when the index's
existing-shards allocator is named `stateless`. A store shared between copies pays for each refresh: in stateless
mode, and on the plugin's Aspen store, each one writes new segments to the shared store and publishes them. An Aspen
index therefore refreshed five times as often as a stateless one for the same reason to refresh less.

Setting the interval from the plugin (an `IndexSettingProvider` writing `index.refresh_interval: 5s`) would not do:
`IndexShard.scheduledRefresh` skips refreshes for a search-idle shard only when the interval is not explicit
(`IndexSettings.isExplicitRefresh`), so every Aspen primary would stop going search-idle.

### The change

The default function of `INDEX_REFRESH_INTERVAL_SETTING` returns `STATELESS_DEFAULT_REFRESH_INTERVAL` when the index's
existing-shards allocator is anything but the gateway allocator (`GatewayAllocator.ALLOCATOR_NAME`), with fast refresh
off as before, instead of only for `stateless`. `RefreshIntervalValidator`, which refuses intervals between 0 and 5 s
on `stateless` indices, is unchanged: other allocators' indices may still set any interval.

### Why it is built this way

It keys on the allocator kind exactly as [change 6](#6-the-in-sync-check-for-shared-store-allocators) does, for the
same reason: only the gateway allocator starts copies from their own local stores; any other allocator starts them
from a store it knows to be elsewhere, shared or remote. The allocator setting is on the index's settings, where a
setting's default function can read it. A new index setting declaring a shared store was considered and not taken: it
would add public API for what the allocator already says. Extending the minimum as well was not wanted: the 5 s floor
is a stateless product rule, not a property of shared stores.

### Compatibility

Indices on the gateway allocator (every index unless a plugin sets another) keep 1 s, and `stateless` keeps 5 s.
Searchable snapshot indices (`searchable_snapshot_allocator`) now report 5 s as their default; they are read-only, so
refreshing them shows nothing new, and the only difference is the default `GET _settings?include_defaults` reports.
The setting is not serialized differently, so there is no transport version.

### Tests

`IndexSettingsTests`: `testSharedStoreAllocatorDefaultRefreshInterval` (an allocator named `test_shared` defaults to
5 s, not explicit), `testGatewayAllocatorDefaultRefreshInterval` (the gateway allocator named explicitly keeps 1 s) and
`testSharedStoreAllocatorExplicitRefreshInterval` (1 s set on a `test_shared` index is accepted and explicit); the
existing `testDefaultRefreshInterval` and stateless tests are unchanged.

## 16. No search warmers on an unsearchable copy

### The problem

Each external refresh runs an index's warmers (`IndexWarmer`): they load the global ordinals of fields mapped with
`eager_global_ordinals`, and the bitset filters of nested documents, so that the next search finds them ready. On an
`INDEX_ONLY` copy no search ever runs, so this only spends the indexing node's heap and CPU. Elasticsearch leaves both
warmers out on indexing nodes, but only in stateless mode, where it goes by the node's role. Outside it, an index given
an `INDEX_ONLY` primary by a role strategy (the plugin's separated indices) warmed for searches it never serves.

### The change

`IndexWarmer.warm` returns before it runs any listener, or records a warm, when the shard's routing entry is not
searchable.

### Why it is built this way

The copy's role says exactly what matters, whether searches run on it, so nothing about the node or the deployment has
to be asked. The check is in `warm` rather than where the listeners are registered because they belong to the index on
the node, not to one copy of it: a node may hold an index-only copy of one shard and a search copy of another.

### Compatibility

`DEFAULT` and `SEARCH_ONLY` copies warm as before. In stateless mode an indexing node already registers no global
ordinals warmer and loads no bitset filters eagerly; its shards now also report no warms in the warmer stats, where they
counted empty ones.

### Tests

`IndexWarmerTests.testWarmsOnlySearchableCopies`: a listener runs, and a warm is recorded, for a copy of each role but
`INDEX_ONLY`. `ShardRoutingRoleIT` and `FieldDataLoadingIT` pass unchanged.

## 17. An election strategy named by a plugin

**Commits:** `Let a plugin name the election strategy`, `Note voting-only nodes in strategy name javadoc`.

### The problem

A plugin registers election strategies through `ClusterCoordinationPlugin.getElectionStrategies()`, but the node uses
the one `cluster.election.strategy` names. A plugin can only supply that setting from `additionalSettings`, and
`Node.mergePluginSettings` refuses to start a node on which two plugins supply the same key. The voting-only node
plugin, in every default distribution, already supplies this one. So no other plugin can select its strategy itself.

### The change

`ClusterCoordinationPlugin.getElectionStrategyName()`, an `Optional<String>`, empty by default. `DiscoveryModule` uses
the name a plugin gives instead of the setting. More than one plugin giving a name is an `IllegalStateException`, even
if the names are equal; a name nobody registered is the same `IllegalArgumentException` as for the setting. Both stop
the node from starting.

### Why it is built this way

- **The name wins over the setting.** The setting always has a value where the voting-only plugin is installed, so a
  name that yielded to it would never apply. A plugin names a strategy because its cluster state is unsafe without
  it, so an operator's setting does not override it either. It is ignored without a message.
- **A name, not a strategy.** Strategies are already registered by name; this only selects among them.
- **Two names fail,** as two reconfigurators or two pre-vote collectors already do in the same class.
- **Merging the plugins' settings more leniently** was rejected: which plugin's value won would depend on load order.

### Compatibility

With no plugin naming a strategy, the setting selects it as before, with the same error for an unknown one.

With one, the voting-only plugin's strategy is not used, and that strategy is the only thing that keeps a voting-only
node from winning an election. The rest of that support stays in place: its transport interceptor, and
`PublicationTransportHandler` for the node itself, fail every response to a voting-only node's publications. So such a
node could be elected and then never commit a state. Voting-only nodes should not be used with a plugin-named strategy
unless it handles them; the javadoc says so.

### Tests

`DiscoveryModuleTests`: `testElectionStrategyFromSetting`, `testElectionStrategyNamedByPluginOverridesSetting` (over no
setting, a known one and an unknown one), `testRejectsMultipleElectionStrategyNames` and `testUnknownElectionStrategy`
(from the setting and from a plugin).

## 18. How a failed cluster state commit surfaces

**Commits:** `Let a service choose how a failed commit surfaces`, `Test the writer is closed before the hook`.

### The problem

When a Lucene commit of the cluster state fails, `PersistedClusterStateService.Writer` throws an `IOError`, which
Elasticsearch's uncaught exception handler turns into the end of the process. For a local disk that is right: whether
the old or the new state is stored is unknown, and restarting reads what is there. On a store that fences a deposed
master, a failed commit is an expected event: the node lost its mastership, or cannot reach the store. It should stop
being master and go on serving its shards.

### The change

A protected method on the service, `RuntimeException onCommitFailure(IOException e)`, supplies the exception the writer
throws. The default does not return: it throws the same `IOError`.

The writer calls it in one place, `Writer.completeCommit`, through which every kind of write commits: full,
incremental, and the term alone. The writer is closed first, so a failed one is never reused, and a failure to close
it is added to `e` as suppressed, as before.

### Why it is built this way

- **A hook on the service, not a flag.** A plugin already supplies the service, and the exception's type is its own to
  choose, so its persisted state can tell a failed commit from other failures.
- **The default throws because `IOError` is an `Error`,** which a method returning `RuntimeException` cannot return.
  Returning `Throwable` would push a cast or a wider `throws` onto the writer.
- **Only the final step of the commit goes through it.** Other failures were never an `IOError`, and still reach the
  caller as they are: an `IOException` while adding documents, flushing or preparing the commit (which is where files
  are synced), and unchecked exceptions such as Lucene's `AlreadyClosedException` at any step. A failure to prepare or
  complete a commit always closes the writer. An earlier one closes it only when Lucene closed its index writer, so
  a persisted state that must never reuse a writer after a failure closes it itself.

### Compatibility

A service that does not override the method behaves as before, `IOError` and its cause included.

### Tests

`PersistedClusterStateServiceTests.testThrowsExceptionFromCommitFailureHook`: for each kind of write, with and without
a failure to close, an override's exception is the one thrown, the closing failure is suppressed in its cause, and the
writer is already closed when the hook runs. The existing `testCrashesWithIOErrorOnCommitFailure` checks the default.

## 19. Cluster state writes open to plugins

**Commits:** `Open cluster state writes to plugin services`, `Document incremental writes after a failure`.

### The problem

`PersistedClusterStateService.Writer` is public, with the full write and the write of a term alone, but its incremental
write was package-private, as was the service's `writeLegacyNodeMetadata`. A plugin's persisted state could therefore
only rewrite the whole state on each update, unless it extended Elasticsearch's own, and could not write the node
metadata file from which a node keeps its ID when its data path holds no cluster state.

### The change

`Writer.writeIncrementalStateAndCommit` and `PersistedClusterStateService.writeLegacyNodeMetadata` are public. No code
changes; their javadoc now states what callers inside the package knew:

- An incremental write needs a full one by the same writer first. The previous state passed must be the one that writer
  last committed, and its `term()` must equal the new state's.
- After any write that failed, the caller writes a full state or closes the writer; it never writes incrementally, not
  even the term alone. A write can fail before its commit and leave the writer open with some of its changes, which the
  next commit would include. For example, if Lucene cannot write a deletes file while flushing, an incremental write
  from the last committed state then stores the index the failed state added and loses the one it removed.
  `LucenePersistedState` guards against this with its `writeNextStateFully` flag.
- The node metadata file is written only once the node's coordination state is durable. Otherwise a crash in between
  could bring the node back under its old ID having forgotten the term it had accepted.

### Why it is built this way

The alternative is a plugin subclassing `GatewayMetaState.LucenePersistedState`, as stateless does, which makes the
incremental write itself. But that class opens a writer in its constructor, when the node starts, and replaces a writer
that failed with a new one. A store fenced by term wants a writer only on the elected master, and never a new one in
the same term.

### Compatibility

Nothing that compiled before behaves differently.

### Tests

None of its own: `PersistedClusterStateServiceTests` and `GatewayMetaStatePersistedStateTests` cover both methods.

## 20. Node metadata from a commit's user data

**Commits:** `Read node metadata from commit user data`, `Name the unreadable version in commit user data`.

### The problem

Each cluster state commit records, in its Lucene user data, the ID and version of the node that wrote it and the oldest
index version in it. At startup a node reads these from its data paths and refuses to start if the version is newer
than its own, or too old to upgrade from directly (`NodeMetadata.verifyUpgradeToCurrentVersion`). The one reader,
`PersistedClusterStateService.nodeMetadata(Path...)`, opens local paths, and the keys are not public. A service whose
commits are in another `Directory` could not make this check.

### The change

`public static NodeMetadata nodeMetadata(Map<String, String> userData)` reads it from the user data of any commit, and
the path version uses it for the first path that has a commit. User data without the node ID or the node version, or
with a version that is not readable, is a `CorruptStateException` naming the key, and the value if it has one. A missing
oldest index version is still `IndexVersions.ZERO`, since older versions did not record it.

### Why it is built this way

Making the keys public instead would have each caller repeat the parsing and tie it to the format. The method returns
`NodeMetadata`, whose public check gives the messages an operator already knows. A damaged commit is an exception of
the kind the class throws for other damage, rather than an assertion, because the caller may have been given a commit
from anywhere.

### Compatibility

Valid commits give the same result from the data paths, node ID check included, and its assertions stay. With
assertions off, damaged user data in the first path is now a `CorruptStateException`: an unreadable or missing version
was a `NumberFormatException`, and a missing node ID was passed over.

### Tests

`PersistedClusterStateServiceTests.testNodeMetadataFromCommitUserData`: the same result as from the data paths, a newer
version refused by the check, no oldest index version, and missing and unreadable values. The path version's existing
tests, there and in `OverrideNodeVersionCommandTests` and `NodeEnvironmentTests`, pass unchanged.

## 21. The metadata upgrade for a plugin's persisted state

**Commits:** `Let plugins upgrade the metadata they load`; `Name the unreadable version in commit user data` corrects
the javadoc.

### The problem

`GatewayMetaState` upgrades the metadata a master-eligible node loads from its data paths. It refuses an index too old
for this version, removes old tier filters, and runs the installed plugins' upgraders of templates and custom metadata.
A plugin's `PersistedStateFactory` is given neither service this needs (`IndexMetadataVerifier`, `MetadataUpgrader`).
Where every master loads its state through such a plugin, no version upgrade would ever run it.

### The change

`ClusterCoordinationPlugin` gains `getPersistedStateFactory(UnaryOperator<Metadata> metadataUpgrade)`, which by default
calls `getPersistedStateFactory()`. `GatewayMetaState` calls the new one, with its own `upgradeMetadataForNode` bound to
both services. The plugin applies the function to every state it loads from durable storage, before using it.

### Why it is built this way

- **An overload on the plugin, not on `PersistedStateFactory`.** The factory is a functional interface that plugins
  implement with a lambda. A second, defaulted method there would leave a plugin that needs the function to write a
  class and also implement the old method, which nothing would call. Here it overrides one method and still returns a
  lambda. Adding a parameter to the existing method would break every implementation.
- **A function, not the two services.** The plugin runs exactly what Elasticsearch runs, and later changes to it, and
  needs to know neither.
- **Applied by the plugin, not by `GatewayMetaState` to what the factory returns.** A plugin may load states long after
  startup, for instance each time its node becomes master.
- **It may be called from any thread, repeatedly.** With the arguments used here, `IndexMetadataVerifier` works only on
  its input, and `MetadataUpgrader` copies the templates on each call. Every upgrader in the repository depends only on
  its input, and `TemplateUpgradeService` already runs the template ones after startup. The javadoc of the two
  upgrader methods in `Plugin` now asks this of all plugins.

It does not cover the version that wrote the state (section 20), nor the archiving of unknown cluster settings
(`ClusterStateUpdaters.upgradeAndArchiveUnknownOrInvalidSettings`, already public).

### Compatibility

Plugins that override the existing method, stateless mode's included, are called through the default and behave as
before. Without a plugin's factory nothing changes.

### Tests

`GatewayMetaStateTests.testPluggablePersistedStateUpgradesLoadedMetadata`: a plugin's factory applies the upgrade, which
still works after startup and returns upgraded metadata as it is, and an index the verifier refuses stops the start. The
existing `testPluggablePersistedStateValidation` covers a plugin with only the old method.

## 22. Which nodes a candidate asks to join

**Commit:** `Let election strategies choose whom to ask`.

### The problem

A candidate sends a start-join request to every node it has discovered. A node that receives one raises its term to the
election's, and stands down if it is the master, before anything checks whether it could join the candidate's cluster.
With voting configurations that is needed: the candidate wins only with other nodes' votes. A strategy that grants each
term through a shared register, as stateless mode's does, elects a node by its own vote alone. Suppose such a node is
started by mistake with the name and seed hosts of another, healthy cluster. That cluster refuses its joins, so it
stands for election in a term above the one it found there, and deposes a master it could never replace; and again at
each later election.

### The change

`ElectionStrategy` gains `shouldSendStartJoinRequest(candidateMasterNode, discoveredNode)`, next to `onNewElection` and
`true` by default. `Coordinator.broadcastStartJoinRequest` asks it for each node before sending the request. It always
sends the request to the candidate itself, without asking.

### Why it is built this way

- **A predicate per node, not a filter of the list.** The strategy answers one question and cannot add, repeat or
  reorder nodes. `Coordinator` can keep the candidate in without checking what a filter returned.
- **The candidate is not up to the strategy.** No election can be won without the candidate's own vote, so a strategy
  has no use for leaving it out.
- **Asked after the strategy allows the election.** Nothing is asked for an election that never starts. The call is on
  the thread that completes `onNewElection`'s listener: with the default strategy that thread holds `Coordinator`'s
  mutex, with one that reads a register it usually does not. The javadoc therefore asks for a cheap method that neither
  blocks nor throws.
- **It covers abdication too.** The abdicating master asks its own strategy which members to ask on behalf of the new
  one. A member that cannot vote for a candidate is no more useful there, and one rule for both is simpler.

It covers start-join requests only. Other messages still carry terms between two such clusters. A node without a master
that discovers the other cluster's master raises its term to that master's before it asks to join. If it then joins its
own cluster, its join request makes its own master stand for election again in the higher term. And a master that is
not yet established cannot validate joins, so a join request from a foreign node raises its term.

### Compatibility

Every existing strategy inherits the default, stateless mode's and the voting-only plugin's included, and asks the nodes
it asked before. A strategy that leaves nodes out must leave enough for an election quorum. A node that is not asked can
still join the elected master once it discovers it.

### Tests

`CoordinatorStartJoinTests`: a node that discovers a stable cluster which refuses its joins elects itself, while that
cluster keeps its master and term; its strategy refuses every node, so the test also shows that the candidate is always
asked. A second test shows that an abdicating master consults its strategy. The existing coordinator tests cover the
default.

## 23. Provider settings kept on failure indices

**Commit:** `Let providers keep failure index settings`.

### The problem

A failure index takes only a fixed list of settings from its data stream's template
(`DataStreamFailureStoreDefinition.SUPPORTED_USER_SETTINGS`), since most template settings are meant for the backing
indices' documents. `MetadataCreateIndexService.aggregateIndexSettings` filters by that list twice: the template and
request settings before the index setting providers run, and the merged settings after. The second pass drops what the
providers added, overruling ones included. That is right for a provider that sets `index.mode`. It is wrong for one that
decides where every index is stored: the failure index is created on local disk, with nothing refused or logged.

### The change

`IndexSettingProvider` gains `keepsSettingsOnFailureIndices()`, `false` by default, next to
`overrulesTemplateAndRequestSettings()`. `IndexSettingProviders.AdditionalSettings` carries the keys that such providers
added, and the second filter leaves those keys alone.

Which value wins follows the existing rules. For a setting outside the fixed list:

| Set, or set to null, by | Ordinary provider | Overruling provider |
|---|---|---|
| The template | the provider's value | the provider's value |
| The create request | the request's value, or none if null | the provider's value |

The template never matters there, because the first filter has already removed its value or null. For a setting in the
list, a template's value or null does beat an ordinary provider, as on any index. The request is not filtered: it
carries the failure store's own settings, among them `index.auto_expand_replicas: 0-1`. A provider that wants another
value there must overrule. The settings a provider is shown have been through the first filter, so it does not see that
value.

### Why it is built this way

- **Declared by the provider.** Keeping every overruling provider's settings would put logsdb's `index.mode` on failure
  indices. Adding keys to the fixed list would also let templates set them.
- **A flag, not a set of keys.** It has the shape of the method next to it, and "which of my settings suit every index"
  is a property of what the provider is for. A plugin with both kinds can register two providers.
- **The second filter stays.** After the first filter, everything it can remove comes from a provider, so leaving out
  the declared keys cannot let a template or request setting through.

### What other code does with such settings

- **First use, rollover and lazy rollover** of a failure store, and a data stream created with one, all go through
  `createFailureStoreIndex` and so `aggregateIndexSettings`.
- **Template validation and simulation, and the data stream API's effective settings,** describe an ordinary or backing
  index. They never apply the failure store's filter, before or after this change.
- **A data stream's own settings** count as template settings when its failure store rolls over, so they are filtered
  too. Changing them updates existing backing indices, not failure indices.
- **An existing index moved into a failure store** (the modify data stream API) and **a restored one** keep their
  settings. No provider runs, and nothing is filtered.
- **A mapping update** adds what `onUpdateMappings` returns to any index, unfiltered, before and after this change.

### Compatibility

No existing provider overrides the method, so each failure index gets the settings it got before. The record
`AdditionalSettings` has a new component; only `IndexSettingProviders` constructs it.

### Tests

`MetadataCreateIndexServiceTests`: a declared setting is kept on a failure index while an overruling provider's
`index.mode`, an ordinary provider's setting and a template's setting are dropped; the precedence above for the template
and for the request, values and nulls, with both kinds of provider. `IndexSettingProvidersTests` and
`DataStreamFailureStoreDefinitionTests` cover the collected keys and the filter.

## 24. A failed load of the state after a later election

**Commit:** `Keep a master whose earlier load fails`.

### The problem

A node that wins an election first asks its persisted state for the latest stored state
(`PersistedState.getLatestStoredState(term, listener)`). In stateful mode the answer is there at once. When the state is
in a shared store the load takes time, and in that time the node can win another election, in a later term. The load for
the earlier term can then fail, and may have to: a store that finds a later term granted must not answer for the
earlier one. `Coordinator.getLatestStoredStateAfterWinningAnElection` made the node a candidate after any such failure,
whatever term it was in by then. So the master of the later term stood down, with nothing wrong in that term. Its last
heartbeat was fresh, so no node stood for election until that expired, 30 s by default.

Two nodes that form a new cluster together meet this: each one's claims disturb the other's. On a real Aspen system, 4
of 12 such clusters took 50 to 51 s to form, the others 21 to 25 s. With the change, 16 formed in 20 to 22 s each, and
in 6 of them a load failed for an earlier term than the one the node had won.

### The change

The failure makes the node a candidate only if its current term is still the one the load was for. The listener is
failed in both cases.

### Why it is built this way

- **As for a failed heartbeat.** In the same class, the failure of a leader's heartbeat makes the node a candidate only
  in the term of that heartbeat, by the same comparison.
- **Under one lock.** The term is compared and the node made a candidate under `Coordinator`'s mutex, which every change
  of term holds, so no election can come between the two.
- **The listener still fails.** It belongs to the earlier term: it fails the joins that won that election, whose senders
  try again. The joins of the later term are in another `JoinHelper.CandidateJoinAccumulator`, with a load of their own.
- **A late success needs no change.** It submits the earlier election's task to the master service. `NodeJoinExecutor`
  refuses it if a later term's task or state is there already, and `Coordinator.publish` refuses a state of any term
  but the current one, before anything that makes the node stand down.

### Compatibility

A persisted state that answers at once, the default, completes the load before any other election, so nothing changes.
Otherwise only a failure for an earlier term is handled differently.

### Tests

`CoordinatorLatestStoredStateTests` holds the loads of a one-node cluster. A load that fails after the node has won a
later term does not depose it, before or after its first publication in that term (this test fails without the change);
nor does one that succeeds then. A load that fails in the current term makes the node stand for election again.

## 25. New public API at a glance

| API | Purpose |
|---|---|
| `EngineTranslog` | The translog as the engine uses it |
| `Translog#totalDiskSpace()` | The space the translog lives on, for the flush threshold cap |
| `TranslogProvider`, `ShardTranslogContext`, `LocalTranslogProvider` | Where a shard's translog lives |
| `EnginePlugin#getTranslogProvider(IndexSettings)` | A plugin's per-index provider |
| `EngineConfig#getTranslogProvider()`, `EngineConfig.Builder#translogProvider` | The provider carried to the engine |
| `IndexService#getTranslogProvider()`, `IndexShard#getTranslogProvider()`, `IndexShard#translogContext()` | The provider of an index and a shard |
| `IndexModule` constructor taking a `TranslogProvider` | The old constructor stays, with the local provider |
| `Store#trimUnsafeCommits(CheckedFunction<String, Long, IOException>)` | The `Path` form is deprecated |
| `TranslogConfig.hasTranslog(IndexSettings)` | The rule `hasTranslog()` applies, before a shard exists |
| `Setting.Property.UnmodifiableOnRestore` | An index setting a restore can neither change nor remove |
| `Store#estimateSizeInBytes()` | A store's size without its data-set size |
| `RestoredIndexMetadataValidator`, `ClusterPlugin#getRestoredIndexMetadataValidators()` | A plugin's check of each restored index, before the restore changes anything |
| `ShardRoutingRoleStrategy#newEmptyRole(int, IndexMetadata)`, `#newReplicaRole(IndexMetadata)`, `#newRestoredRole(int, IndexMetadata)` | A copy's role chosen per index |
| `RoutingTable.Builder#updateNumberOfReplicas(int, String[], Predicate<String>, Function<String, IndexMetadata>)` | A replica count change that tells the strategy each index; the forms without the lookup are deprecated |
| `Engine#getSegmentInfo(SegmentInfos)`, `#getSegmentInfo(SegmentInfos, boolean, boolean)` | Now `protected final`: segment reporting for engines in plugins |
| `ClusterCoordinationPlugin#getElectionStrategyName()` | The election strategy a plugin requires, over the setting |
| `PersistedClusterStateService#onCommitFailure(IOException)` | Protected: the exception a failed cluster state commit throws |
| `PersistedClusterStateService.Writer#writeIncrementalStateAndCommit`, `PersistedClusterStateService#writeLegacyNodeMetadata` | Now public, for a plugin's persisted state |
| `PersistedClusterStateService#nodeMetadata(Map<String, String>)` | Which node and version wrote a cluster state commit, from its user data |
| `ClusterCoordinationPlugin#getPersistedStateFactory(UnaryOperator<Metadata>)` | A plugin's persisted state, given the upgrade to apply to metadata it loads |
| `ElectionStrategy#shouldSendStartJoinRequest(DiscoveryNode, DiscoveryNode)` | Which discovered nodes a candidate asks to join it |
| `IndexSettingProvider#keepsSettingsOnFailureIndices()`, `IndexSettingProviders.AdditionalSettings#failureIndexSettings()` | Whether a provider's settings are kept on failure indices, and the keys of those that are |
| (none) | Sections 13, 15, 16 and 24 add behaviour only |
| `IndexStorePlugin.DirectoryFactory#sharesStoreAcrossCopies()`, `Store#sharesStoreAcrossCopies()`, a `Store` constructor taking it | A store type whose copies share one store, so a primary relocation copies nothing |

## 26. Compatibility

For clusters that do not use these extension points, nothing changes:
- **MockNode:** the change is in the test framework, and every existing test's settings stay identical.
- **The translog provider:** every index without a plugin provider gets `LocalTranslogProvider`, which runs the code
  that was at the call sites before. The protected hooks `commitIndexWriter` and `newIndexDeletionPolicy` change
  their parameter type from `Translog` to `EngineTranslog`. That is source-incompatible for subclasses of
  `InternalEngine` that override them; in this repository there are stateless's `IndexEngine` and a few tests. Code
  that called `InternalEngine.getTranslog()` (package-private) and needs the concrete class goes through
  `EngineTestCase.getTranslog(Engine)`.
- **The in-sync check:** an assertion only; indices on the gateway allocator are checked as before.
- **Index settings a restore keeps:** no existing setting has the new property, so every restore behaves as before.
- **The size alone for shard placement:** the same size is read; only an unused estimate is skipped.
- **Restored index metadata validators:** none exist unless a plugin supplies one; `RestoreService`'s constructor gains
  a parameter.
- **Per-index shard roles:** the new strategy methods default to the old ones, so a strategy that does not override
  them gives the same roles; the deprecated `updateNumberOfReplicas` forms behave as before.
- **wait_for refresh to search copies:** only a searchable primary with unpromotable copies behaves differently.
- **Copy-free primary relocation:** false unless a store type declares a shared store; no other store changes.
- **The 5 s refresh default:** indices on the gateway allocator keep 1 s; searchable snapshot indices report a 5 s
  default, which changes nothing for a read-only index.
- **No search warmers on an unsearchable copy:** only `INDEX_ONLY` copies differ, and only a role strategy makes one.
- **An election strategy named by a plugin:** the setting decides unless a plugin names one.
- **How a failed cluster state commit surfaces:** still an `IOError` unless a plugin's service overrides the hook.
- **Cluster state writes open to plugins:** visibility only.
- **Node metadata from a commit's user data:** the same result for valid commits; damaged ones fail more clearly.
- **The metadata upgrade for a plugin's persisted state:** the new method calls the old one unless overridden.
- **Which nodes a candidate asks to join:** every discovered node, unless a strategy overrides the new method.
- **Provider settings kept on failure indices:** filtered as before, unless a provider overrides the new method.
- **A failed load of the state after a later election:** only a load that completes later, for a term already past,
  differs.

## 27. Reviewing tips

- **Read in commit order.** Each commit is one coherent change with its tests.
- **Look for the key.** Almost every change outside new types is a branch on something only a plugin enables; the
  `else` side is the code that was there before.
- **The plugin side.** To see the extension points in use, read this repository's code, described in
  [Design.md](Design.md). `x-pack/plugin/stateless` in the fork's checkout shows how Elastic uses the hooks this fork
  generalises.
