# Hot and Warm Tiers Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** On a hot node every Aspen shard copy of an open index keeps a lucene-aspen serve-first mirror under its
shard folder, the tier defaulting from the node's data-tier roles; index moves between tiers stay copy-free
relocations; a hot shard's local bytes count in disk accounting.

**Architecture:** Three node settings in `AspenNodeSettings` (the tier's default computed from `node.roles`);
`AspenMirrors` (folder, trash, free-space floor from Elasticsearch's high watermark, open-mirror registry), ported from
lucene-aspen-opensearch; `AspenDirectoryFactory` opens hot shards with `MirrorOptions` and moves leftovers to the
trash; `AspenShardDirectory.estimateSizeInBytes` reports `localBytes`; `AspenServeFirstWait`, a node component
injected into the two recovery actions, makes new hot copies wait without holding a thread when serve-first is off.
No fork or lucene-aspen change.

**Tech Stack:** Scala 3, sbt, Elasticsearch 9.7.0-SNAPSHOT (fork branch `lucene-on-aspen`), lucene-aspen
(`MirrorOptions`, `AspenDirectory.localBytes`, `AspenDirectory.waitUntilLocal`), ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-20-hot-and-warm-tiers-design.md`

**Reference port:** `../lucene-aspen-opensearch/src/main/scala/io/github/aspen_ddp/lucene/opensearch/`:
`AspenMirrors.scala` (port nearly whole), `AspenServeFirstWait.scala` (`await`'s logic and messages; the trigger
changes), `AspenNodeSettings.scala` (`NodeTier`, `MirrorServeFirst`, `MirrorWaitTimeout`, `effectiveWait` and their
scaladoc, including "Serve-first off is a preference, not a guarantee"), `AspenDirectoryFactory.scala`
(`newDirectory`'s mirror choice), `AspenEnginePlugin.scala` (`nodeMirror`, thresholds, startup sweep); tests
`AspenHotTierSuite`, `AspenMirrorsSuite`, `AspenServeFirstWaitSuite`, and the hot-tier tests of
`AspenDirectoryFactorySuite`. Port behaviour and tests; adapt to Elasticsearch's APIs.

## Global Constraints

- Settings, all `Setting.Property.NodeScope`, static: `aspen.node.tier` ∈ {`hot`, `warm`}, any other value an
  `IllegalArgumentException` naming the key; unset, `hot` iff `DiscoveryNode.getRolesFromSettings(settings)` contains
  `data_hot` and none of `data`, `data_warm`, `data_cold`, `data_frozen`, else `warm`. `aspen.mirror.serve_first`
  default `true`. `aspen.mirror.wait_timeout` default `20m`, min `0s`.
- Effective wait: `max(0, min(aspen.mirror.wait_timeout, indices.recovery.recovery_activity_timeout - 1 minute))`,
  the activity timeout read at each wait (`clusterService.getClusterSettings.get(...)`).
- Mirror folder `<shardPath.getDataPath>/aspen-mirror`; trash `<shardPath.getRootDataPath>/aspen-mirror-trash/
  <index UUID>-<shard>-<random UUID>`; trash thread `aspen-mirror-delete` (daemon, one at most).
- Hot shards open with `MirrorOptions(path, waitOnOpen = false, showBeforeLocal = serveFirst, minFreeBytes = floor)`,
  only for an open index (`IndexMetadata.State.OPEN`); everything else opens remote.
- Floor: 0 when `cluster.routing.allocation.disk.threshold_enabled` is false, else
  `DiskThresholdSettings.getFreeBytesThresholdHighStage(ByteSizeValue.ofBytes(totalSpace)).getBytes`.
- Never wait on Aspen or a download on the cluster applier thread; never block a thread for the serve-first wait.
- Code under `io.github.aspen_ddp.lucene.elasticsearch`; Scala 3 quiet syntax; crash-only.
- Entitlements: only for an observed `NotEntitledException`, reason beside each.
- `docs/Design.md` (and `docs/ElasticsearchForkDesign.md` where it applies) is updated in the same commit as the
  behaviour it describes.
- `DataTierAllocationDecider` is x-pack: the in-process cluster has no `_tier_preference` enforcement, so in-process
  tests move indices with `index.routing.allocation.require._name`; `_tier_preference` moves are tested by
  `scripts/check-plugin-aspen.sh` on the local distribution, which includes it.

## Review Focus

1. A node with `node.roles: [data_hot]` but no `aspen.client.config`: starts, no mirror, and the "ignored" warning
   names `aspen.node.tier` only if it is set explicitly (a tier derived from roles is not "set").
2. An index closed then reopened on a hot node: closed, its shard opens remote and the leftover mirror goes to the
   trash; reopened, it mirrors again from scratch, without `MirrorInUse`.
3. A primary relocation to a hot node with serve-first off, cancelled mid-wait (the target removed by a reroute
   `cancel` or the index's filter changed back): the wait ends within one poll step, the source was never asked to
   swap, and writes continue on the source throughout.
4. The mirror's file system cannot be found (`Files.getFileStore` fails): the floor is 0, logged at debug, and the
   shard opens.
5. Store stats (`_stats`, `ClusterInfo`) for a hot shard whose open is still pending: 0, returned at once.

Each has its test in the owning task (1 in Task 1, 4 in Task 2, 2 and 5 in Task 3, 3 in Task 5).

---

### Task 1: Tier and mirror settings

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenNodeSettings.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPlugin.scala` (`startAspen`'s warning)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenNodeSettingsSuite.scala`,
  `AspenPluginSuite.scala`

**Interfaces:**
- Produces: `AspenNodeSettings.NodeTier: Setting[String]` (default computed from roles),
  `MirrorServeFirst: Setting[java.lang.Boolean]`, `MirrorWaitTimeout: Setting[TimeValue]`;
  `def isHot(settings: Settings): Boolean`; `def tierFromRoles(settings: Settings): String`;
  `def effectiveWait(waitTimeout: TimeValue, activityTimeout: TimeValue): FiniteDuration`; `all` and
  `cacheSettingsSet` include the three (rename `cacheSettingsSet` to `nodeSettingsSet` if it reads better; update
  callers).

- [ ] **Step 1: Write the failing tests** in `AspenNodeSettingsSuite`:
  - `"the tier comes from the node's roles"`: `node.roles` `[data_hot]` → hot; `[data_hot, data_content]` → hot;
    `[master, data_hot, data_content]` → hot; default roles (no `node.roles`) → warm; `[data_warm]`, `[data_cold]`,
    `[data_content]`, `[data_hot, data_warm]`, `[data_hot, data_frozen]`, `[data]`, `[master]` → warm.
  - `"aspen.node.tier overrides the roles"`: `[data_hot]` with `warm` → warm; `[data_warm]` with `hot` → hot.
  - `"an invalid tier is refused"`: `aspen.node.tier: cold` → `IllegalArgumentException` whose message contains
    `aspen.node.tier` and `cold`.
  - `"the mirror settings default to serve first and 20 minutes"`: keys, defaults, node scope, not dynamic.
  - `"effectiveWait stays a minute under the recovery activity timeout"`: (20m, 30m) → 20 min; (20m, 10m) → 9 min;
    (20m, 30s) → 0; (0s, 30m) → 0.
  - In `AspenPluginSuite`, `"a node without an Aspen client warns about tier settings it sets, not derived ones"`:
    `node.roles: [master, data_hot]` alone → no warning naming `aspen.node.tier`; with `aspen.node.tier: hot` and
    `aspen.mirror.serve_first: false` → one warning naming both (use the suite's existing log capture).
- [ ] **Step 2: Run** `sbt 'testOnly *AspenNodeSettingsSuite *AspenPluginSuite'` — expect compile failure.
- [ ] **Step 3: Implement** the settings (`new Setting[String](key, (s: Settings) => tierFromRoles(s), parser,
  NodeScope)`), helpers and scaladoc ported from the reference (the serve-first-off preference text, with
  Elasticsearch's names). `isHot` reads `NodeTier.get`.
- [ ] **Step 4: Run** the suites — expect PASS.
- [ ] **Step 5: Commit** `feat: the node's tier and mirror settings` (Design.md: settings list in a new
  "Hot and warm tiers" section, marked planned for the rest).

### Task 2: `AspenMirrors`

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenMirrors.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenMirrorsSuite.scala`

**Interfaces:**
- Produces (object `AspenMirrors`): `Folder = "aspen-mirror"`, `TrashFolder = "aspen-mirror-trash"`;
  `def folder(shardPath: ShardPath): Path`; `def trash(rootDataPath: Path): Path`;
  `def floorBytes(thresholds: DiskThresholdSettings, fileStore: FileStore): Long`;
  `def mirrorOptions(serveFirst: Boolean, thresholds: DiskThresholdSettings)(shardPath: ShardPath): MirrorOptions`;
  `def opening(folder: Path, opened: Future[Directory])(using ExecutionContext): Unit`;
  `def inUse(folder: Path): Boolean`; `def deleteLeftover(shardPath: ShardPath): Unit`;
  `def sweepTrash(rootDataPaths: Seq[Path]): Unit`.

- [ ] **Step 1: Port `AspenMirrorsSuite`'s tests**, adapted: folder and trash paths (a custom data path's shard: the
  trash under its own root); `floorBytes` with thresholds disabled → 0, `95%` high watermark on a 1000-byte-total
  store → the value `getFreeBytesThresholdHighStage` gives (assert against it, and that it is > 0), an absolute
  `1gb` → `1073741824`, and a dynamic update through `ClusterSettings.applySettings` read by the next call;
  `mirrorOptions` gives `waitOnOpen == false` and `showBeforeLocal == serveFirst`; a store lookup that fails →
  floor 0, logged at debug (Review Focus 4: construct with a shard path whose data path does not exist yet);
  `deleteLeftover` moves the folder into the trash and the sweep empties it; keeps a folder `inUse`; a pending
  `opening` counts as in use until its future fails; `sweepTrash` deletes what a crash left.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenMirrorsSuite'` — expect compile failure.
- [ ] **Step 3: Implement** by porting the reference. `floorBytes` uses
  `thresholds.getFreeBytesThresholdHighStage(ByteSizeValue.ofBytes(fileStore.getTotalSpace)).getBytes` when
  `thresholds.isEnabled`; delete with Elasticsearch's `org.elasticsearch.core.IOUtils.rm`.
- [ ] **Step 4: Run** the suite — expect PASS.
- [ ] **Step 5: Commit** `feat: hot nodes' mirror folders, trash and floor`.

### Task 3: Hot shards open mirrored, and report their local size

**Files:**
- Modify: `AspenNode.scala` (`mirror: Option[ShardPath => MirrorOptions] = None` parameter),
  `AspenPlugin.scala` (`startAspen` takes the `ClusterService`; builds `DiskThresholdSettings(settings,
  clusterService.getClusterSettings)` and, on a hot node, `nodeMirror`; passes it to `newAspenNode`'s `AspenNode`;
  sweeps the trash of every `nodeDataPaths()` at start; logs the tier at info on a hot node, naming its source),
  `AspenDirectoryFactory.scala`, `AspenShardDirectory.scala`, `TestAspenPlugin.scala` (pass `mirror` through)
- Test: `AspenDirectoryFactorySuite.scala`

**Interfaces:**
- Consumes: Task 1's `isHot`, `MirrorServeFirst`; Task 2's `mirrorOptions`, `opening`, `deleteLeftover`,
  `sweepTrash`, `folder`.
- Produces: `AspenNode.mirror`; `AspenShardDirectory.estimateSizeInBytes` = the opened `AspenDirectory`'s
  `localBytes` (via `FilterDirectory.unwrap` of `AspenPendingDirectory.directory`), 0 while pending or for any
  other directory, never throwing.

- [ ] **Step 1: Write the failing tests** in `AspenDirectoryFactorySuite` (port the reference's hot-tier tests):
  - `"on a hot node an open index's shard opens with a mirror under its shard folder, without waiting"` (the
    `Opener` receives `options.mirror` with path `<shard path>/aspen-mirror` and `waitOnOpen == false`; `newDirectory`
    returns while a download is held).
  - `"a closed index's shard on a hot node opens remote, and its leftover mirror moves to the trash"`; then
    `"reopened, it mirrors again"` (Review Focus 2: a second open on the same folder succeeds once the first closed).
  - `"a warm node's shard opens remote and moves a leftover mirror out, never one open in this JVM"`.
  - `"the leftover move happens off the applier thread"`: `newDirectory` returns before the move when the opener's
    thread is held (move inside the open future).
  - `"estimateSizeInBytes reports the mirror's local bytes through the store's wrappers"`; and
    `"is 0 at once while the open is pending"` (Review Focus 5: hold the open with `TestAspenPlugin.OpenGate`, call
    `store.stats`, it returns promptly with size 0).
- [ ] **Step 2: Run** `sbt 'testOnly *AspenDirectoryFactorySuite'` — expect failures.
- [ ] **Step 3: Implement.** In `newDirectory`: `closed = indexSettings.getIndexMetadata.getState ==
  IndexMetadata.State.CLOSE`; the mirror is decided inside the open future, once the `AspenNode` is known
  (`n.mirror.filterNot(_ => closed).map(_(shardPath))`); none → `deleteLeftover(shardPath)` then open, some →
  `sweepTrash(Seq(shardPath.getRootDataPath))` then open with `n.options.copy(mirror = ...)`. Register `opening`
  synchronously in `newDirectory` whenever the node is hot and the index open (before returning), with the open's
  future, so a concurrent leftover move never takes a folder about to be opened.
- [ ] **Step 4: Run** the suite, then `sbt test` — expect PASS.
- [ ] **Step 5: Commit** `feat: hot nodes mirror their Aspen shards` (Design.md: the folder, leftovers, local size;
  the "No local shard folders" bullet updated: 0 bytes on a warm node, the mirror's bytes on a hot one).

### Task 4: Hot tier on the cluster (serve first)

**Files:**
- Create: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenHotTierSuite.scala`

**Interfaces:**
- Consumes: Tasks 1–3. Hot nodes by role: `node.roles: [master, data_hot, data_content]`; warm:
  `[master, data_warm, data_content]` (`data_content` so that indices without a tier preference can sit anywhere);
  one test node hot by `aspen.node.tier: hot` over warm roles.

- [ ] **Step 1: Port the reference's serve-first tests** (its lines 188–345), moving indices with
  `index.routing.allocation.require._name`: a hot node mirrors under the shard folder, a warm one does not; warm to
  hot hands off without waiting for the download and reads end local; hot to warm and index deletion remove the
  mirror folder, a move mid-download included; a restarted hot node reuses its files; a node restarted from hot to
  warm (roles changed through `nodeSettings`) moves its leftover mirror out; `ClusterInfo` records a mirrored shard's
  local size (> 0, and 0 for the same index's shard on a warm node).
- [ ] **Step 2: Run** `sbt 'testOnly *AspenHotTierSuite'` — expect PASS (Tasks 1–3 implement it); fix what fails.
- [ ] **Step 3: Commit** `test: hot and warm tiers on the cluster`.

### Task 5: Serve-first off

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenServeFirstWait.scala`
- Modify: `AspenPlugin.scala` (`createComponents` returns the node's `AspenServeFirstWait`),
  `TransportAspenReplicaRecoveryAction.scala`, `TransportAspenPrimaryRelocationAction.scala` (both `@Inject` it)
- Test: `AspenServeFirstWaitSuite.scala`, `AspenHotTierSuite.scala`

**Interfaces:**
- Produces: `final class AspenServeFirstWait(enabled: Boolean, waitFor: () => FiniteDuration, threadPool:
  ThreadPool)` with `def beforeServing(shard: IndexShard, listener: ActionListener[Void]): Unit` — completes
  `listener` at once unless `enabled` (hot node, serve-first off) and the shard's index is open; otherwise first
  awaits the pending directory's open without blocking (add `AspenPendingDirectory.opening: Future[Directory]`), then
  polls `waitUntilLocal` in steps of at most `PollStep = 1.second` on `threadPool.generic()`, rescheduled with
  `threadPool.schedule` between steps, until local, the floor holds (returned before its step), overdue, the shard
  closed, or the recovery cancelled; logs the reference's warning at the limit or under the floor; never fails the
  listener for these. `object AspenServeFirstWait.waits(enabled: Boolean, routing: ShardRouting, indexSettings:
  IndexSettings): Boolean` — true for a peer recovery target (replica, or relocation target) of an open Aspen
  index.
- Consumes: Task 1's `effectiveWait`; `RecoverySettings.INDICES_RECOVERY_ACTIVITY_TIMEOUT_SETTING` read from
  `clusterService.getClusterSettings` at each wait.

- [ ] **Step 1: Write the failing tests.** `AspenServeFirstWaitSuite`: `waits` for a replica and a relocating
  primary's target of an open Aspen index; not for a primary's store recovery, a closed index, a non-Aspen index, or
  when disabled; `"the wait holds no thread"` (a fake directory never local, a one-thread pool: the pool runs another
  task during the wait). In `AspenHotTierSuite` (port reference lines 348–578): a relocation to a hot node hands off
  only once the copy is local; at the time limit the copy serves anyway, with the warning; the wait follows a dynamic
  update of `indices.recovery.recovery_activity_timeout`; a promotion is never delayed; a replica promoted while the
  newest commit's download is held keeps every acknowledged write; a hot replica held back by the floor keeps showing
  new writes and becomes local on its own once the floor lifts. New: `"a primary relocation's wait happens before
  the source swaps"` (writes to the index succeed throughout a held wait); `"a cancelled relocation ends its wait"`
  (Review Focus 3: hold the download, start a move to the hot node, cancel it by setting the filter back; the target
  shard is removed within 5 s, the source's engine is still an `AspenPrimaryEngine`, writes succeed).
- [ ] **Step 2: Run** `sbt 'testOnly *AspenServeFirstWaitSuite *AspenHotTierSuite'` — expect failures.
- [ ] **Step 3: Implement.** Replica action: call `beforeServing` before `shard.preRecovery`, continuing on its
  listener. Primary relocation action: in `doExecute`, after `checkAllocation` and `ensureRecoveryNotCancelled`, call
  `beforeServing`, then `ensureRecoveryNotCancelled` again, `prepareForIndexRecovery` and `StartAction` as now. The
  component reads `enabled` from Task 1's settings at construction.
- [ ] **Step 4: Run** the suites, then `sbt test` — expect PASS.
- [ ] **Step 5: Commit** `feat: serve-first off waits for a hot copy` (Design.md: serve-first off, the preference
  section, why the wait sits in the actions).

### Task 6: Real Aspen system, entitlements

**Files:**
- Modify: `scripts/check-plugin-aspen.sh`, `src/main/resources/entitlement-policy.yaml`

- [ ] **Step 1: Extend the script.** The data-only node gets `node.roles: [data_hot, data_content]` (hot by role);
  the first node keeps its roles. Create an index with `index.routing.allocation.include._tier_preference: data_hot`;
  index documents; require mirror files under `es2/data/indices/<uuid>/<shard>/aspen-mirror` within 30 s and no
  `aspen-mirror` under the first node's data; change `_tier_preference` to `data_content` with a `require._name` of
  the first node, require the move, the documents found, and the hot node's mirror folder gone within 30 s; fail on
  any `NotEntitledException`.
- [ ] **Step 2: Run** `sbt pluginZip && scripts/check-plugin-aspen.sh ../elasticsearch ../aspen` — expect the
  entitlement denials the mirror and trash writes meet; note each path.
- [ ] **Step 3: Add** exactly the observed `files` grants (expected `indices` and `aspen-mirror-trash`, relative to
  `data`, `read_write`), each with its reason in the header comment; remove the "added with the stage" line.
- [ ] **Step 4: Run** the script again, then `scripts/check-plugin-loads.sh ../elasticsearch` — expect both to pass.
- [ ] **Step 5: Commit** `feat: hot tier entitlements and end-to-end check` (Design.md "Packaging" and "Testing").

### Task 7: Documents

**Files:**
- Modify: `docs/Design.md`, `docs/ElasticsearchForkDesign.md`, `README.md`, `Todo.txt`

- [ ] **Step 1:** `docs/Design.md`: complete "Hot and warm tiers (implemented, stage 5)" from the spec (tier and its
  default, settings, folder, serve first, serve-first off as a preference, disk, ILM steps that stall on Aspen
  indices, behaviour, tests, known limitations); the route table's tier rows; status line and the plugin's stage list
  marked implemented; operational requirements (hot nodes need local disk for their shards' full size, below the
  high watermark; give hot nodes `data_hot` without `data`). `ElasticsearchForkDesign.md`: stage 5 needed no fork
  change, as disk accounting goes through `ByteSizeDirectory`. README: the tiers. `Todo.txt`: item 5 DONE with spec
  and plan paths and a one-line outcome.
- [ ] **Step 2:** Check whether Elasticsearch's expected-shard-size estimate (`ExpectedShardSizeEstimator`) can
  charge a warm-to-hot move the data-set size without a fork change; if not, document the gap as a known limitation,
  as the spec says. Then check every claim against the code and test names (grep the suites).
- [ ] **Step 3: Commit** `docs: hot and warm tiers implemented`.
