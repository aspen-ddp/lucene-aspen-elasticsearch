# Caches and Warming Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Per-node block cache settings (memory, optional disk tier) and primary warming, ported from
lucene-aspen-opensearch, so a node without the new settings behaves exactly as today.

**Architecture:** Four static node settings in `AspenNodeSettings`; `AspenNodeCache.build` makes the node's own
`BlockCache` once in `AspenPlugin.startAspen`, carried with the prewarm options into every shard directory's
`DirectoryOptions`; `AspenPrimaryEngine` warms new segments from a listener on its internal reference manager, only
inside refreshes of the external one. No fork or lucene-aspen change.

**Tech Stack:** Scala 3, sbt, Elasticsearch 9.7.0-SNAPSHOT (fork branch `lucene-on-aspen`), lucene-aspen
(`BlockCache`, `DiskCacheOptions`, `DiskCacheInUse`, `PrewarmOptions`, `Prewarm`), ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-20-caches-and-warming-design.md`

**Reference port:** `../lucene-aspen-opensearch`: `AspenNodeCache.scala`, `AspenNodeSettings.scala` (cache and prewarm
settings, `prewarmOptions`), `AspenEnginePlugin.scala` (`nodeCache`, `nodeDirectoryOptions`, `close`),
`AspenPrimaryEngine.scala` (`lastWarmed`, `searchRefresh`, `warmNewSegments`, `firstWarms`, `Warm`), and their suites
(`AspenNodeCacheSuite`, `AspenNodeSettingsSuite`, `AspenPrimaryEngineSuite` warming tests). Port behaviour and tests;
adapt to Elasticsearch's APIs.

## Global Constraints

- Settings, all `Setting.Property.NodeScope`, static: `aspen.cache.memory_size` default
  `BlockCache.DefaultMaxBytes` (256mb), min 1 byte; `aspen.cache.disk_size` default `0b`, min `0b`;
  `aspen.prewarm.max_bytes` default `PrewarmOptions().maxBytes` (64mb), min `0b`; `aspen.prewarm.timeout` default
  `PrewarmOptions().timeout` (5s), min `0s`. Either prewarm limit at zero disables warming.
- No cache setting set (`Setting.exists`) → shards use `BlockCache.shared`, exactly as today.
- Disk tier folder: `<nodeEnvironment.nodeDataPaths()(0)>/aspen-cache`, only when `DiscoveryNode.canContainData(settings)`.
- Code under `io.github.aspen_ddp.lucene.elasticsearch`; Scala 3 quiet syntax; crash-only (nothing depends on close).
- Entitlements: add only what is needed, each with its reason beside it.
- `docs/Design.md` is updated in the same commit as the behaviour it describes.
- No change to `../elasticsearch` or `../lucene-aspen`.

## Review Focus

1. A node with `aspen.cache.*` set but no `aspen.client.config` (e.g. a dedicated master without Aspen): it must
   start, build no cache, and log one warning naming the ignored settings.
2. The connection retrying after a failed attempt must reuse the one cache, never reopen the disk tier
   (`DiskCacheInUse` from its own earlier attempt).
3. The direct-memory limit unreadable (the MXBean read throws, or an entitlement refuses it): startup continues, check
   skipped, logged at debug.
4. A primary engine closed or failed while a warm (in-refresh or background) holds readers: every reader reference is
   released exactly once.
5. A relocation hand-off or promotion's engine swap must not wait for the first, whole-index warm.

Each has its test in the owning task (1–3 in Task 2, 4–5 in Task 3).

---

### Task 1: Cache and warming settings

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenNodeSettings.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenNodeSettingsSuite.scala`

**Interfaces:**
- Produces: `AspenNodeSettings.CacheMemorySize: Setting[ByteSizeValue]`, `CacheDiskSize: Setting[ByteSizeValue]`,
  `PrewarmMaxBytes: Setting[ByteSizeValue]`, `PrewarmTimeout: Setting[TimeValue]`;
  `def prewarmOptions(settings: Settings): PrewarmOptions` (lucene-aspen's default with `maxBytes` and `timeout`
  replaced); `def cacheSettingsSet(settings: Settings): Seq[String]` (keys of these four that `settings` sets, in
  declaration order); `all` includes the four.

- [ ] **Step 1: Write the failing tests** in `AspenNodeSettingsSuite`:
  - `"the cache and prewarm settings default to lucene-aspen's values"`: on `Settings.EMPTY`,
    `CacheMemorySize.get(...).getBytes == BlockCache.DefaultMaxBytes`, `CacheDiskSize ... == 0`,
    `prewarmOptions(Settings.EMPTY) == PrewarmOptions()`; keys are `aspen.cache.memory_size`, `aspen.cache.disk_size`,
    `aspen.prewarm.max_bytes`, `aspen.prewarm.timeout`; each `hasNodeScope` and not `isDynamic`.
  - `"the cache memory size must be positive"`: `0b` → `IllegalArgumentException` whose message names the key.
  - `"negative disk size and prewarm limits are refused"`: `-1b` / `-1s` each → `IllegalArgumentException`.
  - `"prewarmOptions reads the limits"`: `max_bytes=1mb, timeout=250ms` → `maxBytes == 1048576`,
    `timeout == 250.millis`, `extensions == PrewarmOptions().extensions`; `max_bytes=0b` → `!enabled`.
  - `"cacheSettingsSet names the cache and warming settings a node sets, in order"`.
  - Extend `"the plugin registers the node settings"` to include the four.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenNodeSettingsSuite'` — expect compile failure (settings undefined).
- [ ] **Step 3: Implement** the settings and helpers in `AspenNodeSettings`, scaladoc on each (what it bounds, where;
  "see docs/Design.md, Caches and warming"). Use `Setting.byteSizeSetting` and `Setting.timeSetting`.
- [ ] **Step 4: Run** the suite — expect PASS.
- [ ] **Step 5: Commit** `feat: cache and prewarm node settings`.

### Task 2: The node's block cache

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenNodeCache.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenNode.scala` (`directoryOptions`)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPlugin.scala` (`startAspen`, `newAspenNode`,
  new `nodeDirectoryOptions`, `close`)
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/TestAspenPlugin.scala` (`newAspenNode`)
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenNodeConnectionSuite.scala` (its `TestPlugin`)
- Create: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenNodeCacheSuite.scala`
- Modify: `docs/Design.md`

**Interfaces:**
- Consumes: Task 1's settings and `prewarmOptions`.
- Produces:
  - `object AspenNodeCache`: `val DiskFolder = "aspen-cache"`;
    `def build(settings: Settings, dataPath: Path, dataNode: Boolean, directMemoryMax: Long): Option[BlockCache]`
    (as the OpenSearch port: `None` if neither cache setting exists; `IllegalArgumentException` naming
    `aspen.cache.memory_size` when over `directMemoryMax`, warn when over half, skip with debug when
    `directMemoryMax <= 0`; disk tier only when `diskBytes > 0 && dataNode`, info log otherwise;
    `DiskCacheInUse`/`IOException` → `IllegalArgumentException` naming `aspen.cache.disk_size` and the path);
    `def directMemoryMax(): Long` — the JVM's `MaxDirectMemorySize` VM option read through
    `ManagementFactory.getPlatformMXBean(classOf[com.sun.management.HotSpotDiagnosticMXBean])`, as Elasticsearch's
    `JvmInfo` reads it (its `Mem` exposes no getter); any failure (including a `NotEntitledException`) returns 0,
    logged at debug.
  - `AspenNode.directoryOptions(nodeId: String, blockCache: BlockCache = BlockCache.shared,
    prewarm: PrewarmOptions = PrewarmOptions()): DirectoryOptions` (existing holder and `lockWait`, plus these).
  - `AspenPlugin`: `@volatile private var nodeCache: Option[(Option[BlockCache], PrewarmOptions)]`, set once in
    `startAspen` before the connection is built; `protected def nodeDirectoryOptions(nodeId: String): DirectoryOptions`
    (fails `IllegalStateException` before `startAspen` built it), used by `newAspenNode`; `close` closes the node's own
    cache best-effort after the connection, never `BlockCache.shared`.
  - On a node without `aspen.client.config`, `startAspen` builds nothing and, if `cacheSettingsSet` is non-empty, logs
    one warning naming them.
  - `TestAspenPlugin.newAspenNode` keeps its system's options but takes `blockCache` and `prewarm` from
    `nodeDirectoryOptions(nodeId)`.

- [ ] **Step 1: Write the failing tests** in `AspenNodeCacheSuite` (port OpenSearch's, with a temp data path, closing
  every cache built): `"no cache setting keeps the shared cache"` (`None`); `"a memory size gives the node its own
  memory-only cache"` (`ne BlockCache.shared`, capacity as set, no disk tier); `"a disk size adds a disk tier under the
  data path"` (memory capacity `BlockCache.DefaultMaxBytes`, `<data>/aspen-cache` exists); `"a disk size on a node
  without the data role builds no tier"`; `"a memory size over the direct memory limit fails, naming the setting"`;
  `"an unknown direct memory limit skips the check"`; `"a disk tier in use fails, naming the setting"`;
  `"directMemoryMax reads the JVM's limit, or 0"` (`>= 0`).
- [ ] **Step 2: Write the failing plugin tests** in `AspenNodeConnectionSuite` (its `TestPlugin` switched to
  `nodeDirectoryOptions(nodeId)`):
  - `"with cache settings, the node's directories carry one cache, the same across connection retries"`: settings with
    `aspen.cache.memory_size=8mb` and `aspen.cache.disk_size=8mb`, first attempts failing; after it connects,
    `aspenNode().get.options.blockCache` is not `BlockCache.shared`, has capacity 8 MiB, `<nodeDataPaths()(0)>/aspen-cache`
    exists, and `attempts.get > 1` (Review Focus 2).
  - `"without cache settings, directories use the shared cache and lucene-aspen's warming limits"`.
  - `"the prewarm settings reach the directories"`: `aspen.prewarm.max_bytes=0b` → `options.prewarm.enabled` false.
  - `"cache settings on a node without an Aspen client are ignored with a warning"` (Review Focus 1): no
    `aspen.client.config`, `aspen.cache.memory_size=8mb`; `startAspen` succeeds, `aspenNode()` is `None`, no
    `aspen-cache` folder, one warn log naming the key (use `LogCapture`).
  - `"close closes the node's own cache"`: after `plugin.close()`, the disk tier's lock is free (a second
    `AspenNodeCache.build` on the same path succeeds).
- [ ] **Step 3: Run** `sbt 'testOnly *AspenNodeCacheSuite *AspenNodeConnectionSuite'` — expect compile failure.
- [ ] **Step 4: Implement** `AspenNodeCache`, `AspenNode.directoryOptions`'s parameters, the `AspenPlugin` changes
  (build with `nodeEnvironment.nodeDataPaths()(0)`, `DiscoveryNode.canContainData(settings)`,
  `AspenNodeCache.directMemoryMax()`), and `TestAspenPlugin.newAspenNode`.
- [ ] **Step 5: Run** both suites — expect PASS. Then `sbt test` — expect all PASS (existing cluster suites set no
  cache setting, so they keep `BlockCache.shared`).
- [ ] **Step 6: Docs.** In `docs/Design.md`: a "Caches and warming (implemented, stage 4)" section covering the
  settings table, one cache per node (shared when unset; built once in `startAspen`, not per retry), the disk tier's
  folder and data-role rule, the start-up checks (direct memory read from the JDK's MXBean, as `JvmInfo` does, 0 =
  unknown), the warning on a node without a client, and close; settings list and operational requirements (direct
  memory covers `aspen.cache.memory_size` besides Netty's buffers; disk tier space under the first data path). Mark
  stage 4 implemented where line 343 says planned (primary warming lands in Task 3).
- [ ] **Step 7: Commit** `feat: the node's block cache and its disk tier`.

### Task 3: Primary warming

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngine.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenEngineFactory.scala:39` (only if the
  constructor's new parameter needs passing; it has a default)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngineSuite.scala` (and `EngineFixture`
  if it needs a way to build the engine with a stub `warm` and given `DirectoryOptions`)
- Modify: `docs/Design.md`

**Interfaces:**
- Consumes: the shard directory's `AspenDirectory.options.prewarm` (Task 2 sets it from node settings).
- Produces: `final class AspenPrimaryEngine(config: EngineConfig, warm: AspenPrimaryEngine.Warm = Prewarm.warm)`;
  `object AspenPrimaryEngine { type Warm = (DirectoryReader, Option[DirectoryReader], PrewarmOptions) => Unit }` with a
  private daemon `firstWarms` pool (threads named `aspen-first-warm`).

Behaviour, ported from OpenSearch's `AspenPrimaryEngine` (see the spec, "Primary warming"): registered in the class
body (after `InternalEngine`'s constructor) only if `prewarm.enabled`; a `ThreadLocal` set by a listener on
`getReferenceManager(SearcherScope.EXTERNAL)`; a listener on `INTERNAL` that, inside an external refresh and when not
stopping and translog recovery is not pending (`pendingTranslogRecovery()`, as `Publishing` uses), warms
`FilterDirectoryReader.unwrap` of current vs `lastWarmed`; the first warm on `firstWarms` with its own `incRef`; the
last-warmed reader released on close, `flushAndClose` and `failEngine` (where the publisher is closed now). The stopping
flag is the publisher's (`Publishing.stopping`) or an engine-level one; the builder picks, as long as both paths see it.

- [ ] **Step 1: Write the failing tests** in `AspenPrimaryEngineSuite`, ported from OpenSearch's (a recording stub
  `warm` unless noted):
  - `"the first refresh after recovery warms the whole index, unwrapped to segment readers"`: previous `None`, every
    leaf a `SegmentReader`, run on an `aspen-first-warm` thread.
  - `"later refreshes warm against the previous reader"`: previous is `Some`, and the new reader has one more segment.
  - `"a refresh that finds nothing new does not warm"`.
  - `"refreshes during translog recovery do not warm"`.
  - `"warming disabled warms nothing"`: prewarm `maxBytes = 0`; no warm call, and the internal manager has only the
    publishing listener beyond `InternalEngine`'s own (compare listener counts with warming enabled).
  - `"an internal refresh (a flush) does not warm; the next search refresh does"`; also a realtime get triggering an
    internal refresh does not warm.
  - `"a failing warm fails the refresh and releases its readers"` (stub throws `AlreadyClosedException`).
  - `"the first warm runs in the background, not holding up the refresh"` (Review Focus 5): stub blocks the first warm
    on a latch; `refresh("test")` returns; then `engine.close()` and a new engine opening the index (as a swap does)
    both complete while it is blocked.
  - `"closing the engine during a warm releases every reader"` (Review Focus 4): after close and the latch's release,
    every reader the stub saw has `getRefCount == 0`.
  - `"the previous reader stays referenced through a warm, even as the engine fails"` (Review Focus 4).
  - `"an interrupted warm leaves the engine open and the thread interrupted"`.
  - `"a refresh fills the block cache with the new segment's warmed files"`: real `Prewarm.warm`, a private
    `BlockCache` in the directory options; after index + `refresh`, the cache's stats show the warmed files' blocks
    (as OpenSearch's test checks), before any search.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenPrimaryEngineSuite'` — expect failures/compile errors.
- [ ] **Step 3: Implement** the warming in `AspenPrimaryEngine`; update its scaladoc (drop "not its warming, which
  comes with stage 4").
- [ ] **Step 4: Run** the suite, then `sbt test` — expect all PASS (`AspenEngineSwapSuite`, `AspenMoveSuite`,
  `AspenRelocationFailureSuite` and `AspenLostPrimarySuite` in particular: hand-offs and promotions with warming on).
- [ ] **Step 5: Docs.** `docs/Design.md`, "Caches and warming": warming on replicas (already: `AspenNrtReaderManager`
  in `AspenSearchEngine`, now with the node's limits) and on primaries (internal listener within external refreshes,
  unwrapping, the first warm in the background and why — the hand-off's engine swap, failure handling, cost: a search
  refresh with new segments waits up to `aspen.prewarm.timeout`; flushes, realtime gets and recoveries never wait).
  Update the primary engine paragraph that says warming comes later.
- [ ] **Step 6: Commit** `feat: the primary warms new segments`.

### Task 4: Entitlement, end-to-end check, docs

**Files:**
- Modify: `src/main/resources/entitlement-policy.yaml`
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPluginSuite.scala:34-40`
- Modify: `scripts/check-plugin-aspen.sh`
- Modify: `docs/Design.md`, `docs/ElasticsearchForkDesign.md`, `Todo.txt`, `README.md` (if it lists node settings)

- [ ] **Step 1: Update the policy test** `"the entitlement policy grants only what the plugin's libraries need"`: the
  granted set adds `files`, and the policy contains exactly one file grant: `relative_path: "aspen-cache"`,
  `relative_to: data`, `mode: read_write`. Run it — expect FAIL.
- [ ] **Step 2: Add the grant** to `entitlement-policy.yaml`, in Elasticsearch's format (see
  `../elasticsearch/modules/apm/src/main/plugin-metadata/entitlement-policy.yaml`), with its reason beside it (the
  block cache's disk tier, `aspen.cache.disk_size`, under the first data path); update the header comment. Run the
  test — expect PASS.
- [ ] **Step 3: Extend the check script.** Start node 2 (`check-node-2`, the data-only node) with
  `-Easpen.cache.disk_size=64mb -Easpen.cache.memory_size=64mb`. After the replica index's searches, fail unless
  `$scratch/es2/data/aspen-cache` exists and holds at least one file, and unless node 1's `data/aspen-cache` does not
  exist. Its existing entitlement-error check covers the rest.
- [ ] **Step 4: Run** `sbt pluginZip && scripts/check-plugin-loads.sh ../elasticsearch && scripts/check-plugin-aspen.sh
  ../elasticsearch ../aspen` — expect both to pass. If a `NotEntitledException` appears (for the disk tier's files, or
  for the MXBean read: that one only logs at debug and skips the check, so look in the debug log too if unsure), add
  the narrowest grant the exception names, with its reason, and adjust Step 1's test. Also confirm the node started
  cleanly with `aspen-cache` present (Elasticsearch's `NodeEnvironment` checks and `elasticsearch-node repurpose` leave
  unknown data-path folders alone: read `NodeEnvironment` and `NodeRepurposeCommand` to confirm, and record the answer).
- [ ] **Step 5: Docs.**
  - `docs/Design.md`: the entitlement (and the header list of policy grants at line ~567), the repurpose finding, the
    check script's disk-tier step, and the test section's mention of the new suites.
  - `docs/ElasticsearchForkDesign.md`: stage 4 needed no fork change — `getReferenceManager` is `protected final` and
    `InternalEngine`'s external refresh runs the internal one on the same thread; the direct-memory limit is read from
    the JDK, as `JvmInfo.Mem` has no getter for it.
  - `Todo.txt`: item 4 marked DONE with its spec and plan, the introduction's "Stage N is built" sentence extended.
  - The spec's status line: implemented.
- [ ] **Step 6: Commit** `feat: the disk tier's entitlement and end-to-end check`.
