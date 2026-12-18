# Stage 3, first part: applier-thread open and restore hook Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `newDirectory` does no Aspen I/O on the cluster applier thread, and a restore changing an Aspen snapshot's
`index.store.type` is refused before anything changes.

**Architecture:** The factory returns an `AspenShardDirectory` over a pending directory whose open runs on the
factory's opener threads; first use waits. A new fork extension point, `ClusterPlugin.getRestoredIndexMetadataValidators`,
is called by `RestoreService` once `index_settings` are applied; the plugin supplies one validator.

**Tech Stack:** Scala 3 (plugin, sbt, ScalaTest), Java 21 (fork, Gradle, ESTestCase / ESIntegTestCase).

**Spec:** `docs/superpowers/specs/2026-12-18-applier-and-restore-design.md`

## Global Constraints

- Plugin: `/home/rakis/devel/lucene-aspen-elasticsearch`, branch `main`; commits end
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Fork: `/home/rakis/devel/elasticsearch`, branch `lucene-on-aspen`; its `AGENTS.md` (summary ≤ 50 chars, 72-col body,
  no AI trailer, commit via `bash -lc 'git commit ...'`); spotless, checkstyle, javadoc on new API; never copy x-pack.
- Fork build: `env JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 ./gradlew`; after the fork change,
  `publishToMavenLocal localDistro`.
- A fork change behaves exactly as before for indices no plugin objects to.
- No reflection or copied server code in the plugin. Crash-only: a lease left behind must expire on its own.
- Lines ≤ 120 columns in plugin sources. Unit suites touching ES logging call `EsLogging.ensure()`.
- Test output goes to `/tmp/claude-1000/s/773651198648/scratchpad/`.
- Elasticsearch's applier thread name: `ClusterApplierService.CLUSTER_UPDATE_THREAD_NAME`
  (`clusterApplierService#updateTask`).
- Connection wait off the applier: the plugin's `aspenConnectWait` (30 s; tests 10 s).

## Review Focus

1. An index deleted while a shard's open is still pending: the late open must not recreate the Aspen index the
   cleaner deleted (orphan). Task 1 pins it: a closed pending directory never creates.
2. Stats (`_stats`, `_cat/shards`) on a shard whose open hangs must answer at once, not block a management thread.
   Task 2 pins it.
3. A restore that drops `index.store.type` with `ignore_index_settings` must be refused like one that changes it.
   Task 4 pins it.
4. A restore of a non-Aspen snapshot that changes `index.store.type` must still be accepted. Task 4 pins it.
5. A multi-index restore with one index refused must create none of them. Task 3 pins it.

---

### Task 1: Pending directory and the factory off the applier (plugin)

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPendingDirectory.scala`
- Modify: `AspenDirectoryFactory.scala`, `AspenShardDirectory.scala`, `AspenTranslogProvider.scala`
  (`aspenDirectoryOf`), `AspenPlugin.scala` (factory wiring; drop `aspenApplierConnectWait`, `aspenOpenTimeout`)
- Modify: `src/test/scala/.../TestAspenPlugin.scala` (its `aspenOpenDirectory` override follows the new signature)
- Test: `src/test/scala/.../AspenDirectoryFactorySuite.scala`

**Interfaces:**
- Produces:
  - `final class AspenPendingDirectory(name: String, opened: Future[Directory]) extends Directory`: every method awaits
    `opened` (no bound of its own: each step of the open is bounded by Aspen's `ioTimeout` and the connection wait) and
    delegates. A failed open throws `IOException` (an `IOException` cause as is, anything else wrapped, message naming
    `name`). `def isOpen: Boolean` (completed successfully), `def directory: Directory` (awaits),
    `def isClosed: Boolean`. `close()` is idempotent: closes the directory now if opened, else when it opens.
  - `AspenDirectoryFactory(node: FiniteDuration => Option[AspenNode], configured: () => Boolean,
    connectWait: FiniteDuration, openDirectory: (AspenNode, String, DirectoryOptions, () => Boolean) => Future[Directory]
    = AspenDirectoryFactory.openOrCreate)`; `openTimeout`, `OpenTimeout` and `ConnectWait` go.
  - `AspenDirectoryFactory.openOrCreate(n, name, options, mayCreate: () => Boolean)`: on `NoSuchIndex`, fails with
    `IOException("... closed before its Aspen index was created")` instead of creating when `mayCreate()` is false.
  - `AspenPlugin.aspenOpenDirectory(node, name, options, mayCreate: () => Boolean)` (protected, tests wrap it).
  - `AspenTranslogProvider.aspenDirectoryOf(store)` also unwraps through an `AspenPendingDirectory` (`directory`).

`newDirectory` synchronously: refuses a replica routing (as now); throws `IllegalStateException(NoNodeMessage)` when
`configured()` is false. Then, on `openers`: `node(connectWait)`, `openDirectory(n, name, n.options, () => !pending.isClosed)`,
`setLockToken` (closing the directory if it throws). Returns `AspenShardDirectory(pending)` without waiting.
`AspenShardDirectory.estimateDataSetSizeInBytes` is 0 while its `in` is an `AspenPendingDirectory` not yet open.

- [ ] **Step 1: Write the failing tests** in `AspenDirectoryFactorySuite` (rewrite the timeout and connection-wait
  tests; the rest keep their assertions, now made after first use):
  - `"newDirectory returns at once while the open is held, and the first use waits for it"`: `openDirectory` returns a
    `Promise` future; `newDirectory` returns within 1 s; `Future(blocking(dir.listAll()))` is not completed after
    500 ms; complete the promise with an `AspenDirectory`-backed directory; the listing completes.
  - `"newDirectory never waits for the node's connection"`: `node` blocks on a latch; `newDirectory` returns within
    1 s; release; first use succeeds; the duration passed to `node` equals the factory's `connectWait` and was asked on
    a thread named `aspen-directory-open`.
  - `"a failed open fails the first use with an IOException naming the index"`: open fails with
    `RuntimeException("boom")`; `intercept[IOException](dir.listAll())` message contains `elasticsearch/<uuid>/0`,
    cause message `boom`.
  - `"a shard closed while its open is pending closes the directory when it opens"`: close the returned directory,
    then complete the promise; the opened directory's `close` is called (`Promise` observed, as the old timeout test).
  - `"a pending directory closed before its index exists never creates it"`: with the real `openOrCreate` and a
    `node` held on a latch, close the directory, release; first use (or the open's future) fails with "closed before";
    `AspenIndex.open(client, name, ...)` fails with `NoSuchIndex`.
  - `"the data-set size is 0 while the open is pending"`: `estimateDataSetSizeInBytes()` returns 0 within 100 ms while
    the promise is held.
  - `"a directory opened but refused (no AspenDirectory inside) is closed"`: now first use throws `IOException` whose
    cause says `Expected an AspenDirectory`; the inner directory was closed.
  - `"a node without aspen.client.config fails the shard, naming the setting"`: `configured = () => false`, thrown by
    `newDirectory` itself.
  - In `AspenTranslogProviderSuite` (or the factory suite): `aspenDirectoryOf` finds the `AspenDirectory` under
    `AspenShardDirectory(AspenPendingDirectory(...))`.

- [ ] **Step 2: Run them to see them fail**
  Run: `sbt -batch 'testOnly *AspenDirectoryFactorySuite' > .../t1-red.txt 2>&1; tail -40 .../t1-red.txt`
  Expected: compile errors (new signature) or failures on the new tests; none pass.

- [ ] **Step 3: Implement** the interfaces above; update `AspenPlugin`'s factory wiring
  (`AspenDirectoryFactory(aspenNode(_), () => aspenConnection.isDefined, aspenConnectWait, aspenOpenDirectory)`), its
  scaladoc, the factory's scaladoc (no applier bounds; first use waits), and `TestAspenPlugin.aspenOpenDirectory`.

- [ ] **Step 4: Run the suite and the whole test suite**
  Run: `sbt -batch test > .../t1-green.txt 2>&1; grep -E "Tests:|\*\*\* FAILED" .../t1-green.txt`
  Expected: all pass (181 before this plan, plus the new tests).

- [ ] **Step 5: Commit** `feat: open Aspen directories off the applier thread`.

### Task 2: Cluster checks of the applier thread; applier docs (plugin)

**Files:**
- Modify: `src/test/scala/.../TestAspenPlugin.scala` (`TestAspenSystems`: applier-thread recorder, open gate)
- Create: `src/test/scala/.../AspenApplierSuite.scala`
- Modify: `docs/Design.md`, `Todo.txt`, `CLAUDE.md` if it names the applier bounds

**Interfaces:**
- Consumes: Task 1's `aspenOpenDirectory(node, name, options, mayCreate)`.
- Produces in `TestAspenSystems`: `def applierAspenCalls(systemId: String): Seq[String]` (a description of each call
  that reached Aspen through a node's directory, or an open, on a thread whose name contains
  `ClusterApplierService.CLUSTER_UPDATE_THREAD_NAME`); `def holdOpens(systemId: String): OpenGate` with
  `release(): Unit` (holds every `aspenOpenDirectory` of the system until released) and `failOpens(systemId, times: Int)`
  (the next `times` opens fail with `IOException("simulated open failure")`).

- [ ] **Step 1: Write the failing tests** in `AspenApplierSuite` (two nodes, as `AspenClusterSuite` builds them):
  - `"no cluster applier thread reaches Aspen through a shard's directory"`: create a 3-shard Aspen index, index and
    search, restart the data node, delete the index; `applierAspenCalls(system)` is empty. The recorder checks every
    `CrashableDirectory` method and `aspenOpenDirectory`.
  - `"a node given many Aspen shards while opens hang keeps applying cluster states"`: `holdOpens`; create a 20-shard
    Aspen index (no wait); then create a plain index with 1 shard, 0 replicas; it is green within 10 s; both nodes are
    still in the cluster; `_stats` and `_cat/shards` for the Aspen index answer within 2 s; `release()`; the Aspen
    index is green within 60 s.
  - `"a failed open fails the shard, and its allocation is retried"`: `failOpens(system, 2)`; create a 1-shard Aspen
    index; it is green within 30 s; the shard's routing shows no remaining failed allocation once started.

- [ ] **Step 2: Run against Task 1's parent to see RED**: check out the factory from before Task 1
  (`git stash`-free: `git show <Task1-base>:<factory path>` into place), run
  `sbt -batch 'testOnly *AspenApplierSuite'`, then restore with `git checkout -- <paths>`.
  Expected: the first test records applier calls; the second's plain index is not green within 10 s.
  If the harness changes make the old code not compile, record the RED in the ledger as a ruling with the mutation
  used (put `Await.result(pending, ...)` back into `newDirectory`) instead.

- [ ] **Step 3: Run with Task 1's code**
  Run: `sbt -batch 'testOnly *AspenApplierSuite'` then the whole suite.
  Expected: all pass.

- [ ] **Step 4: Docs.** `docs/Design.md`: the "Shard to Aspen index" bullet describes the background open, first-use
  wait, 0 data-set size while pending, close while pending, and never creating after close; drop the "Blocking on the
  cluster applier thread" known gap; the testing paragraph names `AspenApplierSuite`. Remove every claim that
  lucene-aspen-opensearch opens lazily. `Todo.txt` item 3: drop the applier sentence from "First, ...".

- [ ] **Step 5: Commit** `test: no Aspen I/O on the applier thread; docs`.

### Task 3: Restore validation hook (fork)

**Files (fork):**
- Create: `server/src/main/java/org/elasticsearch/snapshots/RestoredIndexMetadataValidator.java`
- Modify: `server/src/main/java/org/elasticsearch/plugins/ClusterPlugin.java`,
  `server/src/main/java/org/elasticsearch/snapshots/RestoreService.java`,
  `server/src/main/java/org/elasticsearch/node/NodeConstruction.java`,
  `server/src/test/java/org/elasticsearch/snapshots/RestoreServiceTests.java`,
  `server/src/test/java/org/elasticsearch/snapshots/SnapshotResiliencyTestHelper.java`
- Create: `server/src/internalClusterTest/java/org/elasticsearch/snapshots/RestoredIndexMetadataValidatorIT.java`

**Interfaces:**
- Produces:
  - `@FunctionalInterface public interface RestoredIndexMetadataValidator { void validate(Snapshot snapshot,
    IndexMetadata snapshotIndexMetadata, IndexMetadata restoredIndexMetadata); }` — throws to refuse; javadoc says when
    it is called (after `index_settings`/`ignore_index_settings`, before any cluster state change) and that the
    exception's message is the reason given to the user.
  - `ClusterPlugin.getRestoredIndexMetadataValidators()`: `default Collection<RestoredIndexMetadataValidator>`
    returning `List.of()`.
  - `RestoreService` constructor gains `List<RestoredIndexMetadataValidator> restoredIndexMetadataValidators` (last
    parameter); `NodeConstruction` collects them from `pluginsService.filterPlugins(ClusterPlugin.class)`.
  - `static void validateRestoredIndexMetadata(Snapshot, List<RestoredIndexMetadataValidator>, IndexMetadata snapshot,
    IndexMetadata restored)` (package-private): calls each; a `SnapshotRestoreException` propagates as is, any other
    `RuntimeException` becomes `SnapshotRestoreException(snapshot, "cannot restore index [" + name + "]: " + message,
    e)`. Called in the restore cluster-state task right after `updateIndexSettings`, for every index, before any
    index is put, so one refusal fails the whole restore and changes nothing.

- [ ] **Step 1: Write the failing tests.** `RestoreServiceTests`: `testValidateRestoredIndexMetadataWithoutValidators`
  (no exception), `...Accepting` (validator sees the snapshot's and the restored metadata: assert the restored one
  carries the changed setting), `...Refusing` (`SnapshotRestoreException` whose message contains the index name and
  the validator's reason). `RestoredIndexMetadataValidatorIT` with a test plugin refusing when `index.test.locked` is
  changed: a restore changing it fails with the reason and creates no index; restoring two indices, one refused,
  creates neither; a restore not changing it succeeds.

- [ ] **Step 2: Run them to see them fail**
  Run: `$G :server:test --tests org.elasticsearch.snapshots.RestoreServiceTests` and
  `$G :server:internalClusterTest --tests org.elasticsearch.snapshots.RestoredIndexMetadataValidatorIT`
  Expected: compilation failure (missing types).

- [ ] **Step 3: Implement** as in Interfaces.

- [ ] **Step 4: Run** the two above plus `$G :server:test --tests 'org.elasticsearch.snapshots.*'`,
  `$G :server:spotlessApply :server:precommit`.
  Expected: all pass.

- [ ] **Step 5: Commit** (fork, AGENTS.md style) `Let plugins validate restored index metadata`, then
  `$G publishToMavenLocal localDistro`.

### Task 4: The plugin refuses store-type changes on restore; docs (plugin)

**Files:**
- Modify: `AspenPlugin.scala` (override `getRestoredIndexMetadataValidators`), `AspenStoreSettings.scala` (the check)
- Test: `src/test/scala/.../AspenSnapshotSuite.scala`, `AspenStoreSettingsSuite.scala`
- Modify: `scripts/check-plugin-aspen.sh`, `docs/Design.md`, `docs/ElasticsearchForkDesign.md`, `Todo.txt`

**Interfaces:**
- Consumes: Task 3's `RestoredIndexMetadataValidator`, `ClusterPlugin.getRestoredIndexMetadataValidators`.
- Produces: `AspenStoreSettings.checkRestore(snapshot: IndexMetadata, restored: IndexMetadata): Unit` — throws
  `IllegalArgumentException` when the snapshot's `index.aspen.enabled` is true and the restored `index.store.type` is
  not `aspen`, message naming `index.store.type`, the value, and that Aspen indices keep store type `aspen`.

- [ ] **Step 1: Write the failing tests.** `AspenStoreSettingsSuite`: `checkRestore` accepts an unchanged Aspen index,
  refuses a changed store type, refuses a removed one (restored metadata without the setting), accepts any change on a
  non-Aspen index. `AspenSnapshotSuite`: `"a restore changing an Aspen index's store type is refused and creates
  nothing"` (`index_settings` `index.store.type: fs`; exception message contains `index.store.type`; the target
  index does not exist; cluster green); `"... removing it with ignore_index_settings is refused"`; `"a restore of a
  plain index changing its store type still succeeds"`.

- [ ] **Step 2: Run them to see them fail**
  Run: `sbt -batch 'testOnly *AspenStoreSettingsSuite *AspenSnapshotSuite'`
  Expected: compile error for `checkRestore`, then the cluster tests fail (red index instead of a refusal).

- [ ] **Step 3: Implement** `checkRestore` and the plugin override (one validator calling it).

- [ ] **Step 4: Run the whole suite**; then `sbt pluginZip && scripts/check-plugin-loads.sh ../elasticsearch &&
  scripts/check-plugin-aspen.sh ../elasticsearch ../aspen` with the script gaining a check that a restore with
  `index_settings` `index.store.type: fs` fails with HTTP 4xx/5xx naming `index.store.type` and creates no index.
  Expected: all pass; no `NotEntitledException`.

- [ ] **Step 5: Docs.** `docs/ElasticsearchForkDesign.md`: a new fork change (problem, change, why this way —
  including why `IndexMetadataRestoreTransformer` does not fit: a singleton applied before `index_settings` —,
  compatibility, tests). `docs/Design.md`: the snapshots part says such restores are refused; drop the store-type
  red-index gap (replica and auto-expand remain until later in stage 3). `Todo.txt` item 3: drop the restore sentence.

- [ ] **Step 6: Commit** `feat: refuse restores changing an Aspen store type`.
