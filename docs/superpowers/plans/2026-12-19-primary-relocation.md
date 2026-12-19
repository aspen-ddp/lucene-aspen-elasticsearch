# Stage 3, third part: copy-free primary relocation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A started Aspen primary relocates by handing `write.lock` and its primary context to the target, copying
nothing, and `AspenMoveDecider` goes away.

**Architecture:** One fork change: a store whose directory factory declares a shared store sends its primary
relocations to `StatelessPrimaryRelocationAction` even when the primary is searchable. In the plugin: a handler for
that action with two plugin transport handlers (start, on the source; hand-off, on the target); the source blocks
operations through `IndexShard.relocated`, flushes, swaps its engine for an `AspenSearchEngine` via `resetEngine`
(releasing `write.lock`), confirms the release, and hands off; the target opens its writer and activates. Any failure
after the swap fails the source shard.

**Tech Stack:** Scala 3 (plugin, sbt, ScalaTest), Java 21 (fork, Gradle, ESTestCase / ESIntegTestCase), lucene-aspen.

**Spec:** `docs/superpowers/specs/2026-12-19-primary-relocation-design.md`

## Global Constraints

- Plugin: `/home/rakis/devel/lucene-aspen-elasticsearch`, branch `main`; commits end
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Lines ≤ 120 columns in sources and docs.
- Fork: `/home/rakis/devel/elasticsearch`, branch `lucene-on-aspen`; its `AGENTS.md` (summary ≤ 50 chars, 72-col body,
  no AI trailer, commit via `bash -lc 'git commit ...'`); spotless, checkstyle, javadoc on new API.
- Never copy x-pack code (ELv2). `TransportStatelessPrimaryRelocationAction`, `StatelessPrimaryRelocationSourceService`,
  `StatelessPrimaryRelocationTargetService` and `TransportStatelessPrimaryRelocationHandoffAction` are read-only
  references.
- Fork build: `G="env JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 ./gradlew"`; after Task 1,
  `$G publishToMavenLocal localDistro` before any plugin task.
- The fork change behaves exactly as before for every store that does not declare a shared store (the default).
- No reflection or copied server code in the plugin. Crash-only (the handed-off record is in memory only). lucene-aspen
  untouched; lock tokens stay equal to the primary term.
- Never two writers: the target opens its writer only after the source's `IndexWriter` is closed and the release
  confirmed; after the swap the source never writes, and any failure after it fails the source shard (`failShard`)
  before the failure reaches `relocated`.
- No flush, swap or engine open on the cluster applier or a transport thread: Elasticsearch's generic pool.
- Test output goes to `/tmp/claude-1000/s/773651198648/scratchpad/`. Unit suites touching ES logging call
  `EsLogging.ensure()`.
- `Design.md` and `ElasticsearchForkDesign.md` change in the task that changes what they describe.

## Review Focus

1. A relocation started while a primary has a publish retry pending (Aspen briefly failing): the hand-off must fail
   before the swap and the source stay primary, never swap with an unpublished refresh. Task 2 pins it.
2. Realtime GET of a just-written document right after the move, sent to the source's node: it must return the
   document (Elasticsearch reroutes or the source answers from its newest point). Task 3 pins it.
3. A second relocation of the same primary straight after the first (target becomes source): the handed-off record
   of the first must not leak into the second. Task 3 pins it.
4. An Aspen index closed while its primary is mid-relocation, then reopened: it goes green with every document.
   Task 4 pins it.
5. Moving a primary of an index with `refresh_interval: -1` (never refreshed) and unflushed documents: all of them are
   found after the move. Task 3 pins it.

---

### Task 1: Fork — copy-free relocation for a primary on a shared store

**Files:**
- Modify: `server/src/main/java/org/elasticsearch/plugins/IndexStorePlugin.java` (`DirectoryFactory`)
- Modify: `server/src/main/java/org/elasticsearch/index/store/Store.java` (a new constructor overload and accessor)
- Modify: `server/src/main/java/org/elasticsearch/index/IndexService.java` (~589: pass the declaration to the `Store`)
- Modify: `server/src/main/java/org/elasticsearch/indices/recovery/PeerRecoveryTargetService.java` (~315)
- Test: `server/src/internalClusterTest/java/org/elasticsearch/indices/recovery/SharedStorePrimaryRelocationIT.java`
- Docs: `lucene-aspen-elasticsearch/docs/ElasticsearchForkDesign.md` (new section after the last numbered one, change
  map row "Copy-free relocation of a searchable primary" → implemented), `docs/Design.md` (fork list bullet →
  implemented, one paragraph)

**Interfaces:**
- Produces: `IndexStorePlugin.DirectoryFactory#sharesStoreAcrossCopies(): boolean` (default `false`, javadoc: every
  copy of a shard opens one store; declaring it commits the plugin to handling `StatelessPrimaryRelocationAction`, and
  a relocation target finds the source's data in its store). `Store#sharesStoreAcrossCopies(): boolean`.
- `PeerRecoveryTargetService` condition becomes
  `(indexShard.routingEntry().isSearchable() == false || indexShard.store().sharesStoreAcrossCopies())
  && recoveryState.getPrimary()`.

- [ ] **Step 1: Write the failing IT.** A test plugin (`EnginePlugin`, `IndexStorePlugin`, `ActionPlugin`) with a store
  type `shared_test` whose factory delegates to `fs` and declares `sharesStoreAcrossCopies() = true`, and a handler for
  `StatelessPrimaryRelocationAction` that counts calls and then fails the recovery
  (`testSharedStorePrimaryRelocationReachesAction`: 2 nodes, index with `index.store.type: shared_test`, 0 replicas,
  reroute `move` of the primary; `assertBusy` the counter is 1, and the primary stays on its first node with no
  recovery of the target ever recording a recovered file).
  `testDefaultStoreRelocatesByPeerRecovery`: same with `fs`: counter stays 0, the move completes, `_recovery` shows
  files copied.
- [ ] **Step 2: Run** `$G :server:internalClusterTest --tests '*SharedStorePrimaryRelocationIT'` → the first test
  FAILS (counter 0), the second PASSES.
- [ ] **Step 3: Implement** the interface method, the `Store` overload (existing constructors pass `false`), the
  `IndexService` wiring from its directory factory, and the condition.
- [ ] **Step 4: Run** the IT → both PASS; `$G :server:test --tests '*PeerRecoveryTargetServiceTests' --tests
  '*StoreTests'` → PASS; `$G :server:precommit` → PASS.
- [ ] **Step 5: Commit** (fork, AGENTS.md style), e.g. summary `Relocate shared-store primaries copy-free`. Update
  the two plugin docs and commit them in the plugin. Then `$G publishToMavenLocal localDistro`.

### Task 2: Plugin — the engine swap

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenHandoffs.scala`
- Modify: `AspenEngineFactory.scala`, `AspenPrimaryEngine.scala`, `AspenSearchEngine.scala`, `AspenPlugin.scala`
- Test: `src/test/scala/.../AspenPrimaryEngineSuite.scala`, new `AspenEngineSwapSuite.scala` (with `ShardFixture`)

**Interfaces:**
- Produces: `object AspenHandoffs` (JVM-wide, in memory, identity-keyed by `Store`: a reset reuses the shard's store,
  a new shard copy never shares it): `mark(store: Store): Unit`, `isMarked(store: Store): Boolean`,
  `clear(store: Store): Unit`. The plugin clears an entry when the shard closes (an
  `IndexEventListener.beforeIndexShardClosed` registered in `onIndexModule`), so nothing leaks.
- Produces: `AspenEngineFactory.newReadWriteEngine` returns `new AspenSearchEngine(config)` when
  `AspenHandoffs.isMarked(config.getStore)`, before the promotable check.
- Produces: `AspenPrimaryEngine.prepareForEngineReset(): Unit` — flushes (`flush(force = true, waitIfOngoing = true)`),
  refreshes, then throws `IllegalStateException("cannot hand off: ...")` if a publish retry is pending or the last
  refresh is not published.
- Produces: `AspenSearchEngine.index/delete/noOp` on a marked store throw `AlreadyClosedException` (shard not
  available, so Elasticsearch retries the write on the primary); on a replica they keep throwing
  `UnsupportedOperationException` as today.
- Produces: `AspenHandoffs.confirmReleased(store: Store): Unit` — takes `AspenDirectory.WriteLock` through
  `store.directory()` and closes it at once; propagates any exception.

- [ ] **Step 1: Write failing tests** in `AspenEngineSwapSuite`:
  - `"a marked store's factory gives a search engine"`: mark, `newReadWriteEngine(promotableConfig)` is an
    `AspenSearchEngine`; unmarked → `AspenPrimaryEngine`.
  - `"prepareForEngineReset flushes and publishes"`: index 3 docs unrefreshed, call it; a fresh
    `AspenSearchEngine` on the same index sees 3 docs; the last commit holds them.
  - `"prepareForEngineReset refuses while a publish retry is pending"`: the publish test hook throws once; refresh;
    `prepareForEngineReset` throws `IllegalStateException` with the hook still failing.
  - `"closing the old engine releases write.lock for an equal token"`: after prepare and close, a second directory on
    the same index with `setLockToken(sameTerm)` takes `write.lock` without waiting (elapsed < 1 s with `lockWait`
    30 s).
  - `"confirmReleased succeeds after a clean close and fails when the release fails"`: with the fixture's lock wrapper
    making `Lock.close` throw once, `confirmReleased` throws.
  - `"a marked store's search engine rejects writes as shard-not-available"`: `index` throws
    `AlreadyClosedException`; `TransportActions.isShardNotAvailableException(e)` is true.
- [ ] **Step 2: Run** `sbt -batch 'testOnly *AspenEngineSwapSuite'` → FAIL (no `AspenHandoffs`).
- [ ] **Step 3: Implement** the interfaces above; register the close listener in `AspenPlugin.onIndexModule`.
- [ ] **Step 4: Run** the suite → PASS; `sbt -batch test` → all PASS.
- [ ] **Step 5: Commit** `feat: swap a handed-off primary to a search engine`.

### Task 3: Plugin — the relocation handler and primary moves

**Files:**
- Create: `src/main/scala/.../TransportAspenPrimaryRelocationAction.scala`
- Modify: `AspenDirectoryFactory.scala` (`override def sharesStoreAcrossCopies = true`), `AspenPlugin.scala`
  (`getActions` adds the handler; `getAllocationDeciders` drops `AspenMoveDecider`)
- Delete: `AspenMoveDecider.scala`
- Test: `AspenMoveSuite.scala` (rewrite the primary-refusal tests as move tests), `AspenReplicaSuite.scala`
- Docs: `docs/Design.md` ("Primary relocation", "No primary moves…", the allocation bullet, the route table row,
  "Copy-free relocation for a searchable primary" plugin side), all as implemented

**Interfaces:**
- Consumes: Task 1's declaration; Task 2's `AspenHandoffs.mark/confirmReleased/clear`, `prepareForEngineReset`.
- Produces: `TransportAspenPrimaryRelocationAction extends TransportAction[StatelessPrimaryRelocationAction.Request,
  ActionResponse.Empty]`, registered for `StatelessPrimaryRelocationAction.TYPE`; it registers
  `StartAction = "internal:index/shard/recovery/aspen_primary_relocation/start"` (handled on the source, request
  `StatelessPrimaryRelocationAction.Request`, response `ActionResponse.Empty`) and
  `HandoffAction = "internal:index/shard/recovery/aspen_primary_relocation/handoff"` (handled on the target; request
  `AspenHandoffRequest(recoveryId: Long, shardId: ShardId, primaryContext: ReplicationTracker.PrimaryContext,
  retentionLeases: RetentionLeases)`, `Writeable`), both on the generic pool.
- Sequence (spec "The relocation handler" steps 1–7): target `doExecute` → start to source → source
  `relocated(...)`, in the consumer: `prepareForEngineReset` via `resetEngine` after `AspenHandoffs.mark(store)`, then
  `confirmReleased`, then the context with the target's entry replaced by the source's own checkpoint state, the
  target node's peer-recovery retention lease removed (ignore `RetentionLeaseNotFoundException`) and cloned
  (`cloneLocalPeerRecoveryRetentionLease`), and `getRetentionLeases` → hand-off to target → target `preRecovery`,
  `updateRetentionLeasesOnReplica`, stages, `openEngineAndSkipTranslogRecovery`, `activateWithPrimaryContext` → reply.
  Any exception after `mark` → `failShard` first, then fail the consumer's listener.

- [ ] **Step 1: Write failing tests** in `AspenMoveSuite`:
  - `"a reroute move relocates an Aspen primary copy-free while a client indexes"`: 2 nodes, 1 shard, a thread
    indexing with `refresh=false`; reroute `move`; wait green with the primary on node 2; stop indexing; `_recovery`
    for the target: `index.size.recovered_in_bytes == 0`, `index.files.recovered == 0`; count == acknowledged ids;
    the index metadata's primary term unchanged.
  - `"the same with a search replica: the replica finds every document, wait_for reaches it"`.
  - `"an exclusion filter moves every Aspen primary off a node"` (3 shards on node 1, exclude its name).
  - `"rebalancing spreads crowded Aspen primaries after a node joins"` (replaces the old crowded test).
  - `"a node replacement moves Aspen primaries"` (shutdown API `REPLACE`).
  - `"moving twice in a row leaves no handed-off record behind"` (Review Focus 3: move 1→2, then 2→1, then index and
    count).
  - `"an index with refresh_interval -1 keeps unflushed documents across a move"` (Review Focus 5).
  - `"a realtime get of a fresh document right after the move finds it"` (Review Focus 2: get with `realtime=true`
    through a client on the source's node).
  - `"searches keep answering on the source during the hand-off"`.
  - `"a non-Aspen index on the same cluster still relocates by copying files"`.
- [ ] **Step 2: Run** `sbt -batch 'testOnly *AspenMoveSuite'` → FAIL (moves refused by the decider).
- [ ] **Step 3: Implement** the action, the declaration, the registrations; delete the decider and its references.
- [ ] **Step 4: Run** the suite → PASS; `sbt -batch test` → all PASS.
- [ ] **Step 5: Commit** `feat: copy-free primary relocation` (code, tests and Design.md together).

### Task 4: Plugin — aborted hand-offs and failover

**Files:**
- Modify: `TransportAspenPrimaryRelocationAction.scala` (test hooks only if needed: `@volatile var` hooks documented
  "Tests: …", as in `AspenSearchEngine`)
- Test: new `AspenRelocationFailureSuite.scala`
- Docs: `docs/Design.md` (failures: aborted hand-offs, the late-cancel gap, failover meeting relocation)

**Interfaces:**
- Consumes: Task 3's action; `TestAspenSystems` crash and lock wrappers; `AspenClusterOps.lockWaits`.
- Produces: hooks on `object TransportAspenPrimaryRelocationAction`: `beforeRelocated: () => Unit` (source, on the
  start request, before `relocated`), `beforeHandoff: () => Unit` (source, after
  `confirmReleased`, before sending) and `beforeTargetOpen: () => Unit` (target, before opening the engine); each
  exception fails that step.

- [ ] **Step 1: Write failing tests:**
  - `"aborted before the swap: the source stays primary and keeps writing"`: `beforeRelocated` throws on the source;
    then index and count; term unchanged; the source's engine is still `AspenPrimaryEngine`.
  - `"aborted after the swap: the source fails the shard, the primary returns at a higher term with every document"`:
    `beforeTargetOpen` throws; wait green; term + 1; count == acknowledged.
  - `"a hand-off reply that fails after the target opened"`: `beforeHandoff` passes, the target's reply is dropped
    (hook) — same expectations; `lockWaits` on every node is 0.
  - `"a write queued during a hand-off cancelled at the last moment is retried, not failed"`: block in
    `beforeHandoff`, queue a write, cancel the relocation (reroute `cancel`), release; the write is acknowledged and
    found.
  - `"a failed release fails the shard before any hand-off is sent"`: the lock wrapper fails `Lock.close` once on the
    source; no hand-off received by the target (counter); the target never waited for the lock.
  - `"closing the index mid-relocation, before and after the swap, then reopening it"` (Review Focus 4): no hang, no
    lock held (a new directory at the term takes `write.lock` at once), green after reopen with every document.
  - `"deleting the index mid-relocation leaves no Aspen index"`.
  - `"the target's node lost right after the move: failover from the target"`; `"the source's node lost
    mid-relocation"`: both green at a higher term with every acknowledged document.
- [ ] **Step 2: Run** `sbt -batch 'testOnly *AspenRelocationFailureSuite'` → the failing ones FAIL for the expected
  reason (record which pass already: they pin behaviour Task 3 built).
- [ ] **Step 3: Implement** whatever the failures show (hooks; the gap's retryable rejection is Task 2's). If a
  queued bulk write in the late-cancel test fails permanently and no plugin-side change makes it retryable, stop and
  report: the spec's escalation (a fork change to `relocated`) is the user's call.
- [ ] **Step 4: Run** the suite → PASS; `sbt -batch test` → all PASS.
- [ ] **Step 5: Commit** `test: aborted primary relocations and failover`.

### Task 5: Real system and remaining docs

**Files:**
- Modify: `scripts/check-plugin-aspen.sh` (after the replica step: reroute `move` the one-shard index's primary to the
  other node, wait green, both nodes find every document)
- Modify: `Todo.txt` (item 3 DONE, with the spec and plan), `docs/ElasticsearchForkDesign.md` intro point 2 as the
  change's motivation, `README.md` status if it says primaries cannot move, `docs/Design.md` status paragraph (stage 3
  done; fork changes 5 dropped and 6 not needed, each with its reason and `Backlog.txt` item 1)

- [ ] **Step 1: Run** `sbt pluginZip && scripts/check-plugin-loads.sh ../elasticsearch && scripts/check-plugin-aspen.sh
  ../elasticsearch ../aspen` → PASS with the new step, no entitlement errors, no JVMs left.
- [ ] **Step 2: Update** the docs; `awk 'length>120' docs/*.md Todo.txt README.md` prints nothing.
- [ ] **Step 3: Commit** `docs: stage 3 done` (script and docs).
