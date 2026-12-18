# lucene-aspen-elasticsearch Design

This document describes lucene-aspen-elasticsearch: an Elasticsearch plugin that stores each shard's Lucene index and
translog in Aspen through lucene-aspen. It is kept up to date with the code (see `CLAUDE.md`); parts designed but not
yet built are marked **planned**. The dated specs in `docs/superpowers/specs/` record how each part was decided; where
they and this document differ, this document and the code are current. The changes it needs on the Elasticsearch fork
are explained for reviewers in [ElasticsearchForkDesign.md](ElasticsearchForkDesign.md).

**Status:** stages 0 and 1 of 5 are implemented. Stage 0 (`docs/superpowers/plans/2026-12-17-skeleton.md`): the build,
a plugin zip that installs and loads in the fork's distribution with entitlements enforced, and an in-process test
cluster. Stage 1 (`docs/superpowers/specs/2026-12-18-translog-design.md`): the fork's translog provider, the translog
over an `AspenLog`, and the engine factory, tested at the engine level. No index can use them yet: the `aspen` store
type that selects them comes with stage 2. Every part below marked planned is still to come, in the stages of
`docs/superpowers/specs/2026-12-17-lucene-aspen-elasticsearch-design.md`.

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
| replicas receive no writes | the `SHARED_STORE` replication type | shard roles: a `DEFAULT` (searchable) primary and `SEARCH_ONLY` replicas, which Elasticsearch already leaves out of the write path, checkpoints and leases (fork: roles chosen per index) |
| replicas see refreshes | polling at the refresh interval | the primary's refresh notifies search replicas (`indices:admin/refresh/unpromotable`); the replica's engine opens the newest published point |
| realtime get | routed to the primary | already routed to the primary for search replicas |
| copy-free replica recovery | a shared-store recovery source | a handler for `StatelessUnpromotableRelocationAction` |
| copy-free primary relocation | `IndexShard.relocated` changes | a handler for `StatelessPrimaryRelocationAction` (fork: for a searchable primary too) |
| lost primary on any node | `index.shared_store.allocate_lost_primary` | an `ExistingShardsAllocator` named `aspen`, chosen per index |
| local size for disk accounting | `StoreStats` local size | `ByteSizeDirectory` (local size and data-set size) |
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
- **Per-index shard roles (planned, stage 3).**
- **Copy-free relocation for a searchable primary (planned, stage 3).**
- **Generalised stateless-only checks (planned, stage 3):** realtime term vectors on search replicas,
  `Engine.getSegmentInfo`'s visibility.
- **Search replicas kept serving while a lost primary is reallocated (planned, stage 3, conditional).**
- **Non-blocking engine reset (planned, stage 3, probably unneeded).**

## The plugin

`AspenPlugin` (package `io.github.aspen_ddp.lucene.elasticsearch`) is the plugin class. Its parts:

- **Opting in (planned, stage 2).** `index.aspen.enabled`; an `IndexSettingProvider` sets the store type, the `aspen`
  allocator and a zero node-left delay for those indices.
- **Store (planned, stage 2).** The `aspen` store type: one Aspen client per node, an `AspenDirectory` per shard
  (writer or reader by the shard's routing), restarts that reopen the shard's Aspen index, index deletion, snapshots
  and restores.
- **Translog (implemented, stage 1).** A translog over an `AspenLog`, through the fork's translog provider, with no
  local files: see [The translog](#the-translog-implemented-stage-1).
- **Primary engine (implemented, stage 1).** `AspenEngineFactory`: Elasticsearch's own `InternalEngine`, opened once
  older writers are fenced by the primary term. Publishing each refresh to Aspen for search replicas comes with stage 3.
- **Engine plugin (implemented, stage 1).** `AspenPlugin` is an `EnginePlugin`: for an index whose `index.store.type`
  is `aspen` it supplies the engine factory and the translog provider, and for any other index nothing, so
  Elasticsearch's own apply.
- **Search engine, recovery and relocation (planned, stage 3).** A read-only engine for search replicas; copy-free
  replica recovery and primary relocation.
- **Allocation (planned, stage 2).** The `aspen` existing-shards allocator, which declines every shard so the balancer
  places it on any eligible node at once.
- **Caches and warming (planned, stage 4); hot and warm tiers with disk accounting (planned, stage 5).**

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
  its batch is. `close` syncs first, as `Translog.close` does.
- **Fencing.** `AspenEngineFactory` sets the directory's lock token to the config's primary term and takes and
  releases `write.lock` before `InternalEngine`'s constructor, which reads the last commit and opens the translog before
  its `IndexWriter` takes `write.lock`: a live older writer could otherwise commit and trim the log after that read,
  and the new engine would start from a stale commit with operations missing. A higher term takes the lock at once
  (lucene-aspen's token rule); the same term waits for a crashed writer's lease (the directory's `lockWait`); a lower
  term fails with `LockSuperseded`. The fenced writer's next append, sync or commit fails; the failure becomes the
  translog's tragic exception and fails that write. Its engine fails at its next operation, which meets the tragic
  exception, as with Elasticsearch's translog.

## Constraints

- **Elasticsearch version.** The fork tracks Elasticsearch main, now 9.7.0-SNAPSHOT, built with JDK 21. Builds for
  released 9.x versions are not planned yet (`Todo.txt`).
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
  Files under the data path, for mirrors and the block cache's disk tier, are granted with the stages that write them
  (4 and 5), not before: each grant needs an observed or documented need (`CLAUDE.md`), and `AspenPluginSuite` pins
  the policy. Installing the plugin lists the grants for the operator to accept. Elasticsearch accepts the policy (the load check).
  Whether each is enough at runtime is shown once the Aspen client runs (stage 2's `check-plugin-aspen.sh`).
- **No shading.** Elasticsearch's `lib/` holds none of the bundled libraries, where OpenSearch's held protobuf and
  reactor, which the OpenSearch plugin shades (Netty clashed in neither: both keep it in a module), so nothing is shaded
  (`build.sbt`, `shadedPackages`). zstd-jni is bundled: Elasticsearch's
  `lib/` does not have it, and its JNI binds by class name.
- **Netty's JVM-wide settings.** Elasticsearch's launcher sets `io.netty.noUnsafe=true`,
  `io.netty.noKeySetOptimization=true` and `io.netty.recycler.maxCapacityPerThread=0` as system properties
  (`SystemJvmOptions`). They apply to every Netty in the node's JVM, the plugin's bundled Netty (Aspen's client) too,
  but not in `sbt test`, whose JVM has none of them. Their effect on the Aspen client, and whether it needs any of them
  overridden, is checked against a real Aspen system in stage 2 (`Todo.txt`).
- **The load check.** `scripts/check-plugin-loads.sh ../elasticsearch` installs the zip into a copy of the fork's local
  distribution, starts a node (security off, a 1 GB heap: Elasticsearch otherwise sizes its heap from the machine's
  memory) and checks for the "loaded plugin" line, the plugin's linkage check line, and no jar hell or entitlement
  error.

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

The translog and engine suites drive Elasticsearch's own classes without its test bases: the translog suites drive
`AspenTranslog` directly, as `TranslogTests` drives `Translog`, and `EngineFixture` builds `InternalEngine` through
`AspenEngineFactory` the way `EngineTestCase.config` does (a mapper service, a codec, a thread pool, the provider on
its `EngineConfig`). They cover crash and replay, takeovers by term (including one during the old engine's flush, and
an engine waiting for a live writer's lease), acknowledgements waiting for durability, batched bulks replayed and read
by row, generation rolls and trims at flush, and no file under the shard's translog path.

## Key trade-offs

- **Search replicas are never promoted.** A lost primary is allocated afresh on any node; with nothing to copy and
  takeovers ordered by primary term, that is as fast as promotion would be.
- **A fork.** The plugin runs only on the fork's branch until its changes are accepted upstream; the fork is kept
  small by building on the hooks Elasticsearch already has.

## Open work

`Todo.txt` lists the stages still to build and the later items, in order.
