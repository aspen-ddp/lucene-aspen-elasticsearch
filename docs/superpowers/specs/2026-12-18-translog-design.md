# Stage 1: the translog in Aspen

Date: 2026-12-18. Status: draft (builder-checked 2026-12-18).

Parent design: `2026-12-17-lucene-aspen-elasticsearch-design.md` ("The fork", change 1; "The plugin", Translog; "Stages",
1). This document decides what that design left to stage 1: the interface's exact shape, how the Aspen translog fits
Elasticsearch's generation model, and the record kinds Elasticsearch has that OpenSearch lacked.

## Intent

The translog of an Aspen shard lives only in an `AspenLog` in the shard's `AspenDirectory`: no local translog files,
not even scratch ones. A write is acknowledged once it is durable in Aspen; after a crash or a takeover, the next writer
replays what the last commit does not cover; an old writer is fenced by the lock token (the primary term). This is what
lucene-aspen-opensearch's translog does; the work is to give Elasticsearch the extension point OpenSearch already had,
and to port the translog onto it.

The fork change is written to be proposed upstream as is: a general extension point, unchanged behaviour for every
index that does not use it, Elasticsearch's own tests, no mention of Aspen.

## Goals

- A fork change that lets an `EnginePlugin` supply a shard's translog, with every local-file translog call in
  `server` routed through it.
- The Aspen translog, ported from lucene-aspen-opensearch, behind that extension point, with Elasticsearch's stock
  `InternalEngine` (unsubclassed) as the engine that writes it.
- Engine-level tests in the plugin: crash and replay, takeover by a higher term fencing the old writer, acknowledgements
  waiting for durability, batched records, oversized operations, trimming and flushing.

## Non-goals

- The `aspen` store type, `index.aspen.enabled`, the node's Aspen client, cluster tests (stage 2). In stage 1 no index
  in a running cluster uses the Aspen translog; the plugin's engine tests build engines directly over an in-memory
  Aspen system.
- Replicas, relocation, search engines (stage 3).
- Routing the offline `elasticsearch-shard remove-corrupted-data` tool (`RemoveCorruptedShardDataCommand`,
  `TruncateTranslogAction`) through the provider: it repairs local translog files and has nothing to do for a translog
  elsewhere. Stateless's own translog (`x-pack/plugin/stateless`) keeps working as it does, through the local provider.

## Anti-goals

- A local translog file for an Aspen shard, at any point, including during store or peer recovery bootstraps.
- Subclassing `InternalEngine` in the plugin to swap its translog.
- Rewriting `Translog`'s or `InternalEngine`'s behaviour for local translogs: code is moved, not rewritten.
- Copying `x-pack/` code.

## Approaches

Decided in conversation (2026-12-18); the user chose 1.

1. **Extract the interface `InternalEngine` already uses (chosen).** The ~20 `Translog` methods `InternalEngine` calls
   become an interface that `Translog` implements unchanged; the engine's replay, flush and roll logic stays where it
   is. Small, mechanical fork diff, the easiest to propose upstream. The Aspen side emulates Elasticsearch's generation
   model, so the OpenSearch translog is adapted rather than copied.
2. **OpenSearch's higher-level `TranslogManager`.** Move the translog parts of `InternalEngine` (replay, flush
   decisions, rolling) into a manager, as OpenSearch has it. The plugin ports nearly line for line, but `InternalEngine`
   is heavily refactored: a large fork diff against the grain of how Elasticsearch is built.
3. **A `Translog` subclass** (as OpenSearch's `RemoteFsTranslog`). `Translog` is built on local writer, reader and
   checkpoint files; a subclass keeps them or overrides nearly everything. Ruled out by the parent design.

## The fork change

On branch `lucene-on-aspen` of `../elasticsearch`, as one or a few commits (the extension point; routing the call
sites; refusals), each with its tests, following the repository's `AGENTS.md` (spotless, javadoc, no AI trailers,
50/72 commit messages).

### The engine's translog interface

A new interface in `org.elasticsearch.index.translog`, `EngineTranslog` (`Closeable`), with exactly what
`InternalEngine` uses of `Translog` today:

- writing: `add(Operation)`, `add(IndexOperationBatch.TranslogRecord)`, both returning a `Translog.Location`;
- durability: `sync()`, `syncNeeded()`, `ensureSynced(Location, long globalCheckpoint)`,
  `getLastSyncedGlobalCheckpoint()`;
- reading: `readOperation(Location, int rowIndex)`, `newSnapshot(long fromSeqNo, long toSeqNo)`,
  `getLastWriteLocation()`, `getMaxSeqNo()`;
- generations and retention: `currentFileGeneration()`, `getGeneration()`, `getMinGenerationForSeqNo(long)`,
  `sizeInBytesByMinGen(long)`, `shouldRollGeneration()`, `rollGeneration()`, `trimUnreferencedReaders()`,
  `trimOperations(long belowTerm, long aboveSeqNo)`, `getDeletionPolicy()`;
- identity and state: `getTranslogUUID()`, `stats()`, `isOpen()`, `getTragicException()`;
- the disk space the flush threshold scales with (replaces `Environment.getFileStore(translog.location())` in
  `InternalEngine`'s constructor; `IndexSettings.getFlushThresholdSize` caps the threshold at 1% of it). `Translog`
  returns its directory's file store total, as today.

`Translog` implements it with no change in behaviour. `Translog.Location`, `Translog.Snapshot`, `Translog.Operation`,
`TranslogStats` and `TranslogDeletionPolicy` stay the types the interface uses: a location is opaque to the engine
except for ordering and its generation. `InternalEngine`'s field and its package-private `getTranslog()` take the
interface type; tests that need `Translog`'s other methods reach them through the local implementation (the plan
decides the helper). `InternalEngine`'s protected hooks `newTranslogSnapshot` and `translogPersistedSeqNosConsumer`
keep their signatures. Two take the translog itself and change to the interface type:
`commitIndexWriter(IndexWriter, Translog)` and `newIndexDeletionPolicy(EngineConfig, Logger, Translog,
SoftDeletesPolicy)`. Their overrides are updated in the same commit: stateless's `IndexEngine.commitIndexWriter` (it
only passes the translog to `super`), `StatelessConcurrentRefreshIT`, `StatelessPreFlushRelocationIT` and
`InternalEngineTests`. That is a one-word type change in each, made in the fork as an upstream pull request would make
it (the rule against copying `x-pack/` code is about the plugin; editing it in the fork is fine). The alternatives,
keeping `Translog` and downcasting or adding a bridging overload, are harder to defend upstream.

### The provider

`TranslogProvider`, in `org.elasticsearch.index.translog`, says where a shard's translog lives. Its operations:

- `openTranslog(EngineConfig, String translogUUID, TranslogDeletionPolicy, LongSupplier globalCheckpointSupplier,
  LongSupplier primaryTermSupplier, Consumer<LongsRef> persistedSequenceNumbersConsumer)`: the `EngineTranslog` an
  engine writes through; what `InternalEngine.openTranslog` constructs today.
- `readGlobalCheckpoint(ShardTranslogContext, String translogUUID)`: the last synced global checkpoint of a shard with
  no open engine.
- `createEmptyTranslog(ShardTranslogContext, long initialGlobalCheckpoint, long primaryTerm, @Nullable String
  translogUUID)`: a new, empty history; returns its UUID. Replaces `Translog.createEmptyTranslog` at the call sites.
  The `Translog.deleteAll` calls in the two `bootstrap` methods stay: they run only on the `hasTranslog() == false`
  path, where a plugin provider is refused, so they always concern local files.
- `readTranslogStats(EngineConfig, String translogUUID, TranslogDeletionPolicy)` and
  `trimUnreferencedTranslog(EngineConfig, String translogUUID, TranslogDeletionPolicy)` (returns the stats after the
  trim): for engines that open no translog of their own.

`ShardTranslogContext` is a record of what a shard has without an engine: shard id, `IndexSettings`, `TranslogConfig`,
`Store`. `LocalTranslogProvider` (a singleton) holds the code the call sites run today, moved rather than rewritten.

`EnginePlugin` gains `default Optional<TranslogProvider> getTranslogProvider(IndexSettings)` (empty).
`IndicesService` resolves it next to `getEngineFactory`, in the same way: two plugins returning one for an index is an
error, none means `LocalTranslogProvider`. It is passed with the engine factory to `IndexService` and `IndexShard`, and
`IndexShard` sets it on `EngineConfig` (a new field and builder method; `EngineConfig.getTranslogProvider()`, never
null).

### Call sites

| Call site | Today | Through the provider |
|---|---|---|
| `InternalEngine` constructor | `new Translog(...)` | `openTranslog` |
| `InternalEngine` constructor | `store.trimUnsafeCommits(translogPath)` | `store.trimUnsafeCommits` taking a function from translog UUID to global checkpoint, given `readGlobalCheckpoint`; the `Path` overload stays, deprecated, and delegates |
| `IndexShard.readGlobalCheckpointForRecovery` (three callers) | `Translog.readGlobalCheckpoint(path, uuid)` | `readGlobalCheckpoint` |
| `StoreRecovery` (empty store, `bootstrap`), `RecoveryTarget` bootstrap | `Translog.createEmptyTranslog` | `createEmptyTranslog` |
| `ReadOnlyEngine.translogStats` | opens a `Translog` | `readTranslogStats` |
| `NoOpEngine.trimUnreferencedTranslogFiles` | opens a `Translog` | `trimUnreferencedTranslog` |

`IndicesService` builds the `NoOpEngine` of a closed index itself; it reaches the provider through `EngineConfig`
like every other engine. The plan's first step re-greps `server/src/main` for `new Translog(`,
`Translog.createEmptyTranslog`, `Translog.readGlobalCheckpoint`, `Translog.deleteAll` and `resolveTranslog()`: every
hit outside the `translog` package goes through the provider when the change is done, except the offline repair tool,
`TranslogConfig`'s construction in `IndexShard`, and the `deleteAll` calls on the `hasTranslog() == false` paths.

### Refusals

A plugin provider is refused, with a clear message when the index is created or its shard is built:

- on a node with stateless enabled (`DiscoveryNode.isStateless`): stateless has its own translog replication;
- for an index without a translog (`TranslogConfig.hasTranslog() == false`: searchable snapshots, archive indices).

### Fork tests

In Elasticsearch's own suites, the old path beside the new: provider resolution (none, one, two plugins) next to the
engine factory's tests; `InternalEngineTests` running with a test provider (a recording provider over the local
translog, in `test/framework`) to show the engine writes only through it; `IndexShardTests`, `StoreRecoveryTests`,
`StoreTests` and the recovery tests showing each call site uses the provider; `ReadOnlyEngineTests` and
`NoOpEngineTests` for the two read-only operations; the refusals. Existing suites must pass unchanged
(`:server:test` for the touched packages, `:test:framework`, and `:x-pack:plugin:stateless:test` to show stateless is
unaffected). `ElasticsearchForkDesign.md` gains the section for this change, in the shape of the OpenSearch fork
guide's section 4.

## The plugin

Ported from lucene-aspen-opensearch (`AspenTranslogProvider`, `AspenTranslogManager`, `TranslogRecords`, `OpIndex`,
`EngineFixture` and their suites), under `io.github.aspen_ddp.lucene.elasticsearch`, onto the fork's interface. Its
semantics follow the OpenSearch translog's (adding and syncing, oversized-operation chunks, snapshots, trim markers,
retention, the global-checkpoint record, locks, failure), recorded in that project's
`docs/superpowers/specs/2026-12-12-opensearch-translog-design.md` and `2026-12-13-translog-provider-design.md`, except
where this section says otherwise.

### Pieces

- `AspenTranslog`, the `EngineTranslog` over an `AspenLog` named `translog` in the shard's `AspenDirectory`, whose
  history id is the translog UUID.
- `AspenTranslogProvider`, the `TranslogProvider`: `openTranslog` builds an `AspenTranslog`; `readGlobalCheckpoint`
  reads the newest global-checkpoint record through the read-only log view; `createEmptyTranslog` sets the directory's
  lock token to the primary term, takes `write.lock`, opens the log under the new history id, appends a
  global-checkpoint record and trims before it; the two read-only operations as in the OpenSearch plugin.
- `AspenEngineFactory`, the plugin's `EngineFactory`: it fences other writers, then returns
  `new InternalEngine(config)`, Elasticsearch's own engine, unsubclassed. Fencing: set the directory's lock token to
  the config's primary term, then take and release `write.lock`, as the OpenSearch plugin's
  `AspenPrimaryEngine.fenceOtherWriters` does. It has to happen before `InternalEngine`'s constructor, which reads the
  last commit (`trimUnsafeCommits`, `readLastCommittedSegmentsInfo`) and opens the translog before its `IndexWriter`
  takes `write.lock`. A still-live old writer could otherwise commit and trim the translog after that read: the new
  engine would then start from a stale commit, with the operations between it and the trim missing. Stage 3 adds the
  search engine for unpromotable copies to the same factory.
- `AspenPlugin` becomes an `EnginePlugin`: `getEngineFactory` and `getTranslogProvider` return the factory and the
  provider for indices whose `index.store.type` is `aspen`, and are empty otherwise. No index can have that store type
  until stage 2 registers it, so stage 1 changes nothing in a running cluster.

### Generations (differs from the OpenSearch port)

`InternalEngine` decides flushes and trims by generation: `getMinGenerationForSeqNo`, `sizeInBytesByMinGen`,
`rollGeneration` after a flush, `shouldRollGeneration` against `index.translog.generation_threshold_size`, and "the new
commit points to a later generation than the last" to stop flush loops. The OpenSearch port used the log segment as the
generation and never rolled; here that would leave the flush condition stuck while operations share a segment.

So `AspenTranslog` keeps a generation counter of its own. Every global-checkpoint record carries the generation that
was current when it was written. On opening, the counter starts one above the highest generation in the log's
records, or at 1 for a new history, and every operation replayed from the log belongs to that starting generation.
`rollGeneration` syncs, as `Translog.rollGeneration` does, and then increments the counter. `shouldRollGeneration` is true when the current generation's
operations exceed the generation threshold. The `OpIndex` records each operation's generation, so
`getMinGenerationForSeqNo(seqNo)` is the generation of the oldest retained operation with a sequence number at or above
`seqNo` (the current generation if none) and `sizeInBytesByMinGen(gen)` the bytes of retained operations in
generations from `gen` on. A `Translog.Location` carries the generation, the log position packed into
`translogLocation` (segment in the high 32 bits, offset in the low 32; a segment above `Int.MaxValue` fails the
translog, which no real log reaches), and the record's size; both parts grow with every record, so locations order as
the log does, across reopens too.

Monotonic generations matter because a location can outlive the translog that issued it. The engine merges queued
sync requests by taking the greatest location (`Location.compareTo`, generation first), and an engine reset
(`IndexShard.resetEngine`, which stage 3 uses) can hand sync requests from the old engine to the new one. If a reopen
restarted the counter, an old location from a higher generation would win that comparison. The new translog would
then sync only up to the old location's position, and report newer operations durable when they are not. Generations
recorded in the log keep a later position from ever sorting below an earlier one.

One case still gives two writers the same generation: a writer that rolls and then crashes before its next
global-checkpoint record. The next writer starts at that same generation. Its positions all come later in the log, so
locations in the shared generation still sort in log order. An `ensureSynced` for a location from an earlier writer
syncs up to that location's position, and the new writer's log end is already beyond it.

Retention is by the deletion policy's safe-commit local checkpoint, as in the OpenSearch port; generations only shape
the flush decisions and the stats.

### Batched records (new)

Elasticsearch writes a sub-batch of index operations as one `IndexOperationBatch.TranslogRecord`, whose location
covers the whole batch. The Aspen translog stores it as a new record kind holding Elasticsearch's own serialized form
of the batch (`TranslogRecord.writeTo` / `readFrom`, so no copy of its format), subject to the same oversized-record
chunking as operations. The `OpIndex` indexes every row that holds an operation (indexed or no-op rows; preflight
errors carry no sequence number), so retention, replay winners, `getMaxSeqNo` and the persisted-sequence-number
consumer see each row's sequence number. `readOperation(location, rowIndex)` returns that row's operation, and a
batch read with a negative row index fails, as `Translog`'s does; snapshots yield the batch's rows as individual
operations, as `TranslogSnapshot` does.

### Failure, fencing, durability

As in the OpenSearch port. A higher primary term takes `write.lock` at once (lucene-aspen's token rule) and fences the
old writer, whose next append fails and becomes the translog's tragic exception, failing its engine. An acknowledgement
under `index.translog.durability: request` returns only once `ensureSynced` has seen the operation's batch durable in
Aspen; under `async`, the periodic sync makes it durable.

### Plugin tests

Ported suites, against an in-memory Aspen system (Aspen's test fixtures): records (including the batch kind), the
operation index (including generations), the translog (add, sync, read by location and row, generations, flush
decisions), chunks, snapshots, trims, the provider, and an engine fixture that builds Elasticsearch's `InternalEngine`
over an `AspenDirectory`-backed `Store` with the provider on its `EngineConfig`. Engine-level suites (all through `AspenEngineFactory`): crash (drop the
engine without closing, reopen, replay the operations past the last commit, nothing acknowledged lost); takeover (a
second engine at a higher term opens while the first is live; the first fails on its next write, the second sees every
acknowledged operation); acknowledgements wait for durability (an operation whose batch is not yet durable is not
reported synced); batched bulk writes replayed and read back by row; flush after the size threshold, then the
generation advances and the log is trimmed. The plugin's existing suites keep passing.

## Documents

In the same changes: `docs/Design.md` (the translog: as implemented, the generation emulation and batch records as
decisions), `docs/ElasticsearchForkDesign.md` (the new section, the map, the public API list, compatibility), the parent
design's "The fork" change 1 pointing here for its shape, `Todo.txt` (stage 1 done), `README.md` (status).

## Left to the builder

- Commit boundaries in the fork, the test provider's shape, and the helper tests use to reach `Translog` through
  `getTranslog()`.
- The method name for the disk-space query on `EngineTranslog`.
- Whether `TranslogProvider` gets `@UpdateForV10`-style or other annotations Elasticsearch uses for new plugin API
  (Elasticsearch has no `@ExperimentalApi`); javadoc says it is for plugins storing the translog elsewhere.
- Which OpenSearch-port test cases carry over unchanged and which need Elasticsearch's equivalents.

My calls (the user can overrule):
- the interface's name, `EngineTranslog`;
- the provider's five operations, mirroring the OpenSearch fork's;
- the plugin's factory and provider keyed on `index.store.type: aspen` in stage 1;
- fencing in a plugin `EngineFactory` that builds a plain `InternalEngine`;
- changing the two protected hooks' type and updating stateless's pass-through override;
- generations recorded in global-checkpoint records, so they are monotonic across reopens;
- packing the log position into `translogLocation`;
- leaving the `deleteAll` calls on the no-translog paths alone.

A note for stage 2: `NodeEnvironment` writes a test file into a shard's `translog/` folder when that folder exists.
Stage 2 checks that nothing creates the folder for an Aspen shard.
