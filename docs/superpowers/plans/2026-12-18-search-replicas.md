# Stage 3, second part: copy-free search replicas Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Aspen indices get `SEARCH_ONLY` replicas that open the primary's Aspen index in place, recover and move by
an open, and see the primary's refreshes by polling, at once for explicit refreshes and `wait_for`.

**Architecture:** Four small fork changes (per-index roles, realtime term vectors keyed on role, `getSegmentInfo`
protected, `wait_for` reaching unpromotable copies of a searchable primary). In the plugin: a role strategy, an
`InternalEngine` subclass publishing each internal refresh through `AspenNrtPublisher`, a search engine on `Engine`
over `AspenNrtReaderManager`, and a handler for `StatelessUnpromotableRelocationAction`.

**Tech Stack:** Scala 3 (plugin, sbt, ScalaTest), Java 21 (fork, Gradle, ESTestCase / ESIntegTestCase), lucene-aspen.

**Spec:** `docs/superpowers/specs/2026-12-18-search-replicas-design.md`

## Global Constraints

- Plugin: `/home/rakis/devel/lucene-aspen-elasticsearch`, branch `main`; commits end
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Lines ≤ 120 columns.
- Fork: `/home/rakis/devel/elasticsearch`, branch `lucene-on-aspen`; its `AGENTS.md` (summary ≤ 50 chars, 72-col body,
  no AI trailer, commit via `bash -lc 'git commit ...'`); spotless, checkstyle, javadoc on new API; never copy
  x-pack (the stateless `SearchEngine` and `TransportStatelessUnpromotableRelocationAction` are read-only references).
- Fork build: `G="env JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 ./gradlew"`; after the fork tasks,
  `$G publishToMavenLocal localDistro` before any plugin task.
- Each fork change behaves exactly as before for every index no plugin strategy singles out.
- No reflection or copied server code in the plugin. Crash-only. lucene-aspen untouched.
- A replica never takes `write.lock`, sets a lock token, creates the Aspen index, or writes.
- Aspen unreachable never fails a search engine; every waiting listener completes (shown, or failed on close).
- Default replica count set by the settings provider stays 0; `auto_expand_replicas` stays refused; a started Aspen
  primary stays unmovable.
- Test output goes to `/tmp/claude-1000/s/773651198648/scratchpad/`. Unit suites touching ES logging call
  `EsLogging.ensure()`.
- `Design.md` and `ElasticsearchForkDesign.md` change in the task that changes what they describe.

## Review Focus

1. Closing and reopening an Aspen index with replicas: a closed index's copies run `NoOpEngine`; reopening must go
   green with working replicas. Task 7 pins it.
2. Deleting an Aspen index with replicas leaves no Aspen index and no error from a replica's close. Task 7 pins it.
3. After a failover (new primary at a higher term), an explicit refresh must reach the reallocated replicas: the new
   primary publishes on its first refresh after translog recovery. Task 7 pins it.
4. A search-idle replica (no scheduled refresh) must show documents indexed meanwhile on its next search. Task 6 pins
   it.
5. A restore into an Aspen index with `number_of_replicas: 1` gives a `SEARCH_ONLY` replica (the restored-role path).
   Task 7 pins it.

---

### Task 1: Fork — per-index shard roles

**Files:**
- Modify: `server/src/main/java/org/elasticsearch/cluster/routing/ShardRoutingRoleStrategy.java`
- Modify: `server/src/main/java/org/elasticsearch/cluster/routing/IndexRoutingTable.java` (calls at ~539, ~550, ~607)
- Modify: `server/src/main/java/org/elasticsearch/cluster/routing/RoutingTable.java` (`updateNumberOfReplicas`, ~472)
  and its caller `cluster/metadata/MetadataUpdateSettingsService.java` (~311)
- Test: `server/src/test/java/org/elasticsearch/cluster/routing/IndexRoutingTableTests.java`, `RoutingTableTests.java`;
  new `server/src/internalClusterTest/java/org/elasticsearch/cluster/routing/PerIndexShardRoleIT.java`
- Docs: `lucene-aspen-elasticsearch/docs/ElasticsearchForkDesign.md` (new section), `docs/Design.md` (fork list:
  implemented)

**Interfaces:**
- Produces: `default ShardRouting.Role newEmptyRole(int copyIndex, IndexMetadata indexMetadata)`,
  `default ShardRouting.Role newReplicaRole(IndexMetadata indexMetadata)`,
  `default ShardRouting.Role newRestoredRole(int copyIndex, IndexMetadata indexMetadata)`, each delegating to the
  existing method. `RoutingTable.Builder.updateNumberOfReplicas` gets the index metadata of each index (an overload
  taking a `Function<String, IndexMetadata>` or the `ProjectMetadata`; the old signature stays, deprecated, passing
  through to today's role).

- [ ] **Step 1: Write the failing tests.** In `IndexRoutingTableTests`: a strategy whose overloads return
  `SEARCH_ONLY` replicas only for an index named `"special"` and delegate otherwise;
  `testRolesComeFromIndexMetadataForNewIndex` (`initializeAsNew` of `"special"` with 2 replicas → primary `DEFAULT`,
  both replicas `SEARCH_ONLY`; of `"plain"` → all `DEFAULT`); `testRolesComeFromIndexMetadataForRestore` (same through
  `initializeAsNewRestore`). In `RoutingTableTests`: `testUpdateNumberOfReplicasUsesIndexMetadata` (raising `"special"`
  from 0 to 2 replicas gives `SEARCH_ONLY` replicas). `PerIndexShardRoleIT`: a test plugin returning that strategy; a
  2-node cluster; create `"special"` and `"plain"` with 1 replica; assert from the cluster state's routing table the
  roles above (assert on unassigned or initialising shards: the test does not need the replicas to start — follow
  `ShardRoutingRoleIT`'s setup if it does).
- [ ] **Step 2: Run them.** `$G :server:test --tests '*IndexRoutingTableTests' --tests '*RoutingTableTests'`.
  Expected: compile failure (no overloads).
- [ ] **Step 3: Implement** the overloads (javadoc: why — a plugin storing some indices' data once may give those
  indices different roles; a strategy must answer the plain and the metadata forms alike for indices it does not
  single out; may change) and pass the metadata at every call site that knows the index.
- [ ] **Step 4: Run** the unit tests, then `$G :server:internalClusterTest --tests '*PerIndexShardRoleIT'` and
  `$G :server:internalClusterTest --tests '*ShardRoutingRoleIT'`. Expected: PASS.
- [ ] **Step 5:** `$G :server:spotlessApply :server:precommit`. Expected: BUILD SUCCESSFUL.
- [ ] **Step 6: Commit** in the fork: `Let role strategies see index metadata`. Docs section in the plugin repo
  (problem, change, why this way, compatibility), committed `docs: fork change, per-index shard roles`.

### Task 2: Fork — realtime term vectors keyed on role; `getSegmentInfo` protected

**Files:**
- Modify: `server/src/main/java/org/elasticsearch/action/termvectors/TransportTermVectorsAction.java` (~73, ~132)
- Modify: `server/src/main/java/org/elasticsearch/index/engine/Engine.java` (~1423, ~1427)
- Test: `server/src/test/java/org/elasticsearch/action/termvectors/TransportTermVectorsActionTests.java` (create if
  absent) or the action's existing suite; `server/src/test/java/org/elasticsearch/index/engine/EngineTests.java` not
  needed (visibility only)

**Interfaces:**
- Produces: `protected final Segment[] getSegmentInfo(SegmentInfos, boolean verbose, boolean includeVectorFormats)`
  and its one-argument form, both `protected final` (exact parameter list as it is today).

- [ ] **Step 1: Failing test** `testRealtimeOnUnpromotableShardGoesThroughPrimaryWithoutStateless`: on a non-stateless
  node, a realtime request for a shard whose routing is not promotable takes the path today taken only when stateless
  (assert by the path's observable effect, e.g. the `TransportGetFromTranslogAction` request sent, using the suite's
  transport capture); and `testRealtimeOnPromotableShardStaysLocal` (unchanged).
- [ ] **Step 2: Run** `$G :server:test --tests '*TermVectors*'`. Expected: the first FAILS.
- [ ] **Step 3: Implement:** replace the stateless flag's use in the realtime branch by
  `indexShard.routingEntry().isPromotableToPrimary() == false` (in stateless mode this is the same set). Make
  `getSegmentInfo` overloads `protected final`, javadoc'd (for engines in plugins).
- [ ] **Step 4: Run** the suite, then `$G :server:spotlessApply :server:precommit`. Expected: PASS / SUCCESSFUL.
- [ ] **Step 5: Commit** two fork commits: `Key realtime term vectors on shard role`,
  `Let engine subclasses report segments`. Plugin docs: two fork-guide sections, `docs: fork changes, term vectors
  and segments`.

### Task 3: Fork — `refresh=wait_for` reaches unpromotable copies of a searchable primary

**Files:**
- Modify: `server/src/main/java/org/elasticsearch/action/support/replication/PostWriteRefresh.java` (`WAIT_UNTIL`,
  ~52–60)
- Test: `server/src/test/java/org/elasticsearch/action/support/replication/PostWriteRefreshTests.java`

**Interfaces:**
- Consumes: nothing from Tasks 1–2.
- Produces: behaviour only: after a `wait_for` write's refresh listener fires on a searchable primary whose
  replication group has unpromotable shards, `sendUnpromotableRequests(indexShard, generation, forced, …)` runs with
  the primary's current reader generation (take it as `IMMEDIATE` does: the engine's current searcher commit
  generation after the refresh — the builder picks the exact accessor and javadocs it).

- [ ] **Step 1: Failing tests** `testWaitUntilRefreshesUnpromotablesOfSearchablePrimary` (searchable primary, group
  with one unpromotable shard → an unpromotable refresh request is sent after the refresh listener fires) and
  `testWaitUntilWithoutUnpromotablesSendsNothing` (searchable primary, none → no request, as today); the existing
  non-searchable-primary test stays green.
- [ ] **Step 2: Run** `$G :server:test --tests '*PostWriteRefreshTests'`. Expected: the first FAILS.
- [ ] **Step 3: Implement** the branch: `isSearchable() == false` keeps today's flush-listener path; searchable with
  `getReplicationGroup().getRoutingTable().unpromotableShards().size() > 0` sends the unpromotable refresh; otherwise
  as today. Comment why (a role strategy can give a searchable primary unpromotable copies).
- [ ] **Step 4: Run** the suite and `$G :server:spotlessApply :server:precommit`. Expected: PASS / SUCCESSFUL.
- [ ] **Step 5: Commit** fork `Refresh search copies after wait_for writes`; fork-guide section committed in the
  plugin. Then `$G publishToMavenLocal localDistro`. Expected: BUILD SUCCESSFUL.

### Task 4: Plugin — the primary publishes each refresh

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngine.scala`
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/CheckpointUserData.scala` (ported from the
  OpenSearch plugin's, LGPL, keys unchanged: `aspen.primary_term`, local checkpoint, max seq no)
- Modify: `AspenEngineFactory.scala` (`new AspenPrimaryEngine(config)` instead of `new InternalEngine(config)`)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngineSuite.scala` (on `EngineFixture`)

**Interfaces:**
- Produces: `final class AspenPrimaryEngine(config: EngineConfig) extends InternalEngine(config)`; overrides
  `createWriter(Directory, IndexWriterConfig): IndexWriter` (keeps it), `createInternalReaderManager(...)` (super's,
  plus a `ReferenceManager.RefreshListener` that captures `getProcessedLocalCheckpoint` in `beforeRefresh` and, in
  `afterRefresh`, publishes once `pendingTranslogRecovery()` is false: the `AspenNrtPublisher` is built on the first
  such refresh, later ones call `publish()`), and `getCommitExtraUserData(localCheckpoint)` (super's plus
  `CheckpointUserData.PrimaryTermKey`, so every commit also carries the term).
  `object CheckpointUserData { PrimaryTermKey; encode(localCheckpoint, primaryTerm); decode(userData): Decoded }`,
  `Decoded(localCheckpoint: Long, maxSeqNo: Long, primaryTerm: Option[Long])`.
- Note: `createWriter` and `createInternalReaderManager` run inside `InternalEngine`'s constructor: their fields must
  not be reset by Scala initialisers afterwards (`= scala.compiletime.uninitialized`; check with the first test).

- [ ] **Step 1: Failing tests:** `"a refresh publishes the writer's point, carrying the primary term and local
  checkpoint"` (index 3 docs, refresh; an `AspenNrtReaderManager` over a second `AspenDirectory` of the same Aspen
  index shows 3 docs; `CheckpointUserData.decode` of its `segmentInfos` gives term = config's term, local checkpoint
  2); `"nothing is published before translog recovery completes"` (an engine opened with pending recovery: a refresh
  before `recoverFromTranslog` publishes nothing new); `"a commit carries the primary term"`; `"a fenced publish fails
  the engine and the refresh"` (a second engine at a higher term takes the lock; the first's next refresh throws and
  `isClosed` / failed engine).
- [ ] **Step 2: Run** `sbt -batch 'testOnly *AspenPrimaryEngineSuite'`. Expected: compile failure.
- [ ] **Step 3: Implement** as in Interfaces, porting `publish`'s fence handling from the OpenSearch
  `AspenPrimaryEngine` (a `WriterFenced` → `failEngine`, rethrown; failures while closing logged at debug).
- [ ] **Step 4: Run** the suite, then `sbt -batch test`. Expected: all PASS.
- [ ] **Step 5: Commit** `feat: the primary engine publishes each refresh to Aspen`; Design.md (primary engine
  publishes; implemented).

### Task 5: Plugin — the search engine, and replica directories

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenSearchEngine.scala`
- Modify: `AspenEngineFactory.scala` (unpromotable config → `new AspenSearchEngine(config)`, no lock token, no lock)
- Modify: `AspenDirectoryFactory.scala` (a replica routing opens with `mayCreate = () => false` and no lock token)
- Test: new `AspenSearchEngineSuite.scala`; `AspenDirectoryFactorySuite.scala` (replace the replica-refused test)

**Interfaces:**
- Consumes: `CheckpointUserData` (Task 4); `AspenPrimaryEngine` (Task 4) in tests as the publisher.
- Produces: `final class AspenSearchEngine(config: EngineConfig) extends Engine(config)`, ported from the OpenSearch
  `AspenReplicaEngine` onto Elasticsearch's `Engine`; notable members:
  `override def refreshNeeded(): Boolean = true`;
  `override def addPrimaryTermAndGenerationListener(minPrimaryTerm: Long, minGeneration: Long,
  listener: ActionListener[java.lang.Long]): Unit` — completes with the shown point's commit generation from the first
  refresh begun after the call whose shown term (`CheckpointUserData.decode(...).primaryTerm`, a commit's included)
  is ≥ `minPrimaryTerm`; `minGeneration` not compared (spec: ordering); starts a refresh on the `refresh` pool;
  fails remaining listeners on close with `AlreadyClosedException`;
  `segments(...)` via `getSegmentInfo` (Task 2).

- [ ] **Step 1: Failing tests** in `AspenSearchEngineSuite` (a primary `AspenPrimaryEngine` and a search engine over
  separate directories of one Aspen index):
  - `"the search engine shows the primary's published point"`: 5 docs indexed and refreshed on the primary; the
    search engine opened afterwards counts 5;
  - `"maybeRefresh polls Aspen"`: 2 more docs refreshed on the primary; after `maybeRefresh` the search engine counts
    7;
  - `"a term-and-generation listener completes only from a refresh begun after it was added"`: hold a refresh in
    flight (a gate in the test's reader wrapper), add a listener, release: the listener completes only after a second
    refresh shows the newer point;
  - `"a listener for a higher term waits for that term's point"` and `"listeners still waiting fail when the engine
    closes"`;
  - `"Aspen unreachable keeps the shown reader"` (fail the directory's reads for one refresh: no exception from
    `maybeRefresh`, count unchanged, engine open; later refresh catches up);
  - `"the search engine never obtains write.lock nor sets a lock token"` (the directory's lock attempts recorded as
    in `TestAspenPlugin`'s `CrashableDirectory`: none);
  - `"writes and flushes are refused"` (index → `UnsupportedOperationException` as `ReadOnlyEngine` refuses);
  - `"segments are reported"` (non-empty `segments()`);
  - `"a replica opened before any NRT point shows the newest commit"`.
  In `AspenDirectoryFactorySuite`: `"a replica's directory never creates its Aspen index"` and `"a replica's
  directory sets no lock token"`.
- [ ] **Step 2: Run** `sbt -batch 'testOnly *AspenSearchEngineSuite *AspenDirectoryFactorySuite'`. Expected: compile
  failure, then the factory tests FAIL (replica refused).
- [ ] **Step 3: Implement**, following the OpenSearch port for seq-no stats (from the shown point), translog stats
  (empty), refused operations, reader wrapping and internal refresh listeners.
- [ ] **Step 4: Run** the suites and `sbt -batch test`. Expected: all PASS.
- [ ] **Step 5: Commit** `feat: a search engine for Aspen replicas`; Design.md (search engine implemented).

### Task 6: Plugin — role strategy, replica recovery, refusals lifted

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenRoleStrategy.scala`
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/TransportAspenReplicaRecoveryAction.scala`
- Modify: `AspenPlugin.scala` (`with ActionPlugin`; `getShardRoutingRoleStrategy`; `getActions` registering
  `new ActionHandler(StatelessUnpromotableRelocationAction.TYPE, classOf[TransportAspenReplicaRecoveryAction])`)
- Modify: `AspenStoreSettings.scala` (drop the replica refusal; keep `AutoExpandMessage`)
- Test: new `AspenReplicaSuite.scala`; update `AspenSettingsClusterSuite.scala`, `AspenStoreSettingsSuite.scala`

**Interfaces:**
- Consumes: Task 1's overloads; Tasks 4–5's engines; Task 3's `wait_for` behaviour.
- Produces: `object AspenRoleStrategy extends ShardRoutingRoleStrategy` (metadata overloads: Aspen index →
  `DEFAULT` primary, `SEARCH_ONLY` replicas; else `DEFAULT`; plain overloads `DEFAULT`).
  `final class TransportAspenReplicaRecoveryAction @Inject() (transportService: TransportService,
  actionFilters: ActionFilters, peerRecoveryTargetService: PeerRecoveryTargetService, threadPool: ThreadPool)
  extends TransportAction[StatelessUnpromotableRelocationAction.Request, ActionResponse.Empty]`: on the `generic`
  pool, under `peerRecoveryTargetService.getRecoveryRef(recoveryId, shardId)`: check the target's allocation id
  equals the request's; `ensureRecoveryNotCancelled`; `preRecovery(listener)`; `ensureRecoveryNotCancelled`;
  `prepareForIndexRecovery`; `openEngineAndSkipTranslogRecovery`; `notifyEngineOpenedForUnpromotableRecovery`;
  `ensureRecoveryNotCancelled`; respond. Copies nothing; never contacts the source.

- [ ] **Step 1: Failing tests** in `AspenReplicaSuite` (3 nodes):
  - `"an Aspen index with 2 replicas goes green, its replicas SEARCH_ONLY, recovered copying nothing"` (roles from
    the routing table; `_recovery` shows 0 bytes and 0 files for each replica);
  - `"no replica's directory obtains write.lock or sets a token"` (the test plugin's recorder);
  - `"each replica finds documents after _refresh, refresh=true and refresh=wait_for"` (searches with
    `preference=_shards:0|_only_nodes:<replica node>`; 3 separate documents, each found at once);
  - `"without an explicit refresh, a replica shows new documents within 3 refresh intervals"`
    (`index.refresh_interval: 1s`, poll up to 3 s);
  - `"realtime get, multi-get and term vectors on a replica see an unrefreshed document"`
    (`refresh_interval: -1`, `preference=_only_nodes:<replica node>`);
  - `"Review Focus 4: a search-idle replica shows documents indexed meanwhile on its next search"`
    (`index.search.idle.after: 1s`, no explicit `refresh_interval`; idle, index, search on the replica → found);
  - `"replicas can be added to and removed from an Aspen index"` (0 → 2 → 1, green each time);
  - `"a plain index on the same cluster keeps DEFAULT replicas recovered by copying files"`;
  - `"auto_expand_replicas is still refused"`.
  Update `AspenSettingsClusterSuite`'s refusal test: replicas accepted, auto-expand refused.
- [ ] **Step 2: Run** `sbt -batch 'testOnly *AspenReplicaSuite *AspenSettingsClusterSuite *AspenStoreSettingsSuite'`.
  Expected: FAIL (replicas refused).
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** the suites, then `sbt -batch test`. Expected: all PASS.
- [ ] **Step 5: Commit** `feat: copy-free search replicas for Aspen indices`; Design.md (replicas implemented;
  interim refusals narrowed), Todo.txt item 3 (replicas done; the stage 1 `createEmptyTranslog` check answered for
  replicas).

### Task 7: Plugin — replica moves and failures

**Files:**
- Modify: `AspenMoveDecider.scala` (refuse only when `shardRouting.primary`; message names primaries)
- Test: `AspenReplicaSuite.scala` (add), `AspenMoveSuite.scala` (primary still refused)

**Interfaces:**
- Consumes: Task 6.
- Produces: `AspenMoveDecider.Message = "primaries of index.aspen.enabled indices cannot be moved until copy-free
  primary relocation (stage 3)"`.

- [ ] **Step 1: Failing tests** in `AspenReplicaSuite`:
  - `"a replica moves by reroute and by an exclusion filter, copying nothing"` (recovery bytes 0; searches work on
    the new node);
  - `"a replica's node lost: the replica is reallocated and searches on it work"`;
  - `"the primary's node lost: a new primary at a higher term, replicas reallocated, no document lost; Review Focus
    3: an explicit refresh then reaches the replicas"`;
  - `"Aspen unreachable for a replica's node: the replica keeps serving what it showed, and catches up"` (the test
    plugin's `failOpens` / read failure hooks for one node);
  - `"Review Focus 1: closing and reopening an Aspen index with replicas goes green and the replicas search"`;
  - `"Review Focus 2: deleting an Aspen index with replicas leaves no Aspen index"`;
  - `"Review Focus 5: a snapshot restored with number_of_replicas 1 gets a SEARCH_ONLY replica that searches"`.
  `AspenMoveSuite`: the existing tests keep asserting a primary cannot move, with the new message.
- [ ] **Step 2: Run** `sbt -batch 'testOnly *AspenReplicaSuite *AspenMoveSuite'`. Expected: the move test FAILS
  (replica refused); others as they fall.
- [ ] **Step 3: Implement** the decider change; fix any failure the other tests expose (systematic debugging; a
  needed design change is a ledgered ruling).
- [ ] **Step 4: Run** `sbt -batch test`. Expected: all PASS.
- [ ] **Step 5: Commit** `feat: Aspen replicas move copy-free`; Design.md (moves: replicas yes, primaries until the
  next spec; failure behaviour with replicas; Backlog item 1 still the gap).

### Task 8: Real system and docs

**Files:**
- Modify: `scripts/check-plugin-aspen.sh` (an index with `number_of_replicas: 1` on the two nodes; index, `_refresh`,
  search with `preference=_only_nodes` on each node; both find the documents)
- Modify: `docs/Design.md`, `docs/ElasticsearchForkDesign.md` (final pass), `Todo.txt`, `README.md` if it mentions
  replicas refused

- [ ] **Step 1:** Extend the script; run `sbt pluginZip && scripts/check-plugin-loads.sh ../elasticsearch &&
  scripts/check-plugin-aspen.sh ../elasticsearch ../aspen`. Expected: `OK: plugin loads`, `OK: the plugin ran
  against a real Aspen system`, no `NotEntitledException` (an observed one gets an entitlement with its reason).
- [ ] **Step 2:** Final doc pass: every part of the spec marked implemented, fork changes 1–4 in the fork guide's
  tables, `Todo.txt` item 3 leaving only primary relocation.
- [ ] **Step 3: Commit** `docs: copy-free search replicas` (and `test:` for the script).
