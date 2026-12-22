# Pushed Refreshes to Search Replicas Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** After each publish that moves the point forward, an Aspen primary tells its search copies, which refresh on
the message instead of polling Aspen at every scheduled refresh; a slow fallback poll covers lost messages.

**Architecture:** The primary engine announces (term, `SegmentInfos` version) after each publish, through a per-engine
coalescing sender that runs the plugin's own action `indices:internal/aspen/published`. That action fans out to the
nodes holding the shard's assigned search copies. Each replica's handler tells its `AspenSearchEngine`, which skips
announcements it already shows, refreshes on the others (or lets a search-idle shard record a pending refresh), and
answers `refreshNeeded` true only for an unshown announcement or after the fallback interval.

**Tech Stack:** Scala 3, Elasticsearch 9.7.0-SNAPSHOT (fork branch `lucene-on-aspen`, unchanged), lucene-aspen
(unchanged), ScalaTest via `sbt`.

**Spec:** `docs/superpowers/specs/2026-12-21-pushed-refreshes-design.md`

## Global Constraints

- No fork change, no lucene-aspen change, no reflection, no copied server code, nothing from `x-pack/`.
- Action name `indices:internal/aspen/published`; its node-level handler `indices:internal/aspen/published[n]`.
- Setting `index.aspen.replica_fallback_poll_interval`: index scope, dynamic, default `30s`, minimum `1s`.
- A notification never fails a shard and the primary's refresh never waits on it; failures are logged at debug.
- Crash-only: nothing must be released on close; a lost notification is covered by the fallback poll.
- Code under `io.github.aspen_ddp.lucene.elasticsearch`; Scala 3 quiet syntax; scaladoc on each new class and method
  in the project's style (what it does and why, its failure behaviour).
- Commits on `main`, ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Test command: `sbt 'testOnly *SuiteName -- -z "substring"'`; the full run is `sbt test`.

## Review Focus

1. A burst of `refresh=wait_for` writes: the primary sends at most one announcement in flight per shard, plus the
   newest waiting one (Task 3's coalescing test).
2. A replica whose poll is in flight when an announcement arrives still shows the announced point without waiting for
   a scheduled refresh (Task 2, "an announcement during a poll in flight").
3. A search-idle replica searched right after an announcement, before its next scheduled refresh, finds the new
   document (the existing `AspenReplicaSuite` "Review Focus 4" test, which must keep passing; Task 5).
4. A replica being created or recovered when an announcement arrives: answered OK and ignored, never failing
   (Task 5, the handler's missing-shard branch; covered by the existing replica recovery tests staying green).
5. Changing `index.aspen.replica_fallback_poll_interval` on a live index takes effect without reopening the shard
   (Task 1, read from the live `IndexSettings` at each call; Task 2's fallback test sets it through the fixture).

---

### Task 1: The fallback poll interval setting

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenStoreSettings.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPlugin.scala` (`getSettings`)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenStoreSettingsSuite.scala`

**Interfaces:**
- Produces: `AspenStoreSettings.ReplicaFallbackPollInterval: Setting[TimeValue]`.

- [ ] **Step 1: Write the failing tests** in `AspenStoreSettingsSuite`:
  - `test("the replica fallback poll interval defaults to 30s and is a dynamic index setting")`: `get(Settings.EMPTY)`
    is `TimeValue.timeValueSeconds(30)`; `isDynamic` and `hasIndexScope` are true; the key is
    `index.aspen.replica_fallback_poll_interval`.
  - `test("the replica fallback poll interval refuses less than 1s")`: `get` of `"500ms"` throws
    `IllegalArgumentException`.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenStoreSettingsSuite'`. Expected: compile failure (no such member).
- [ ] **Step 3: Implement** `Setting.timeSetting(key, 30s, 1s, Property.IndexScope, Property.Dynamic)` with scaladoc
  (the longest a replica goes without polling while nothing is announced; read at each use, so a change applies at
  once). Register it in `AspenPlugin.getSettings` next to `AspenStoreSettings.Enabled`.
- [ ] **Step 4: Run** the suite. Expected: PASS.
- [ ] **Step 5: Commit** `feat: replica fallback poll interval setting`.

### Task 2: Announcements on the search engine

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenSearchEngine.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenSearchEngineSuite.scala`

**Interfaces:**
- Consumes: `AspenStoreSettings.ReplicaFallbackPollInterval`.
- Produces:
  - `def announced(primaryTerm: Long, version: Long): Boolean` records the announcement (keeping the newest by term,
    then version) and answers whether it is unshown. A handed-off primary's engine always answers false and records
    nothing.
  - `def refreshForAnnouncement(): Unit` queues a blocking refresh on the refresh pool. It shares
    `refreshForListeners`'s guard (`listenersRefreshQueued`), so at most one is queued, and it is covered by a
    queued one that has not begun.
  - `override def refreshNeeded(): Boolean`: true if the recorded announcement is unshown, or if the last poll began
    at least the fallback interval ago (`config.getThreadPool.relativeTimeInNanos`; read the setting from
    `config.getIndexSettings.getSettings` at each call). The clock starts as the engine opens and restarts as each
    `poll` begins, whatever started it.
  - `Shown` gains `version: Long` (`infos.getVersion` in `Shown.of`). Shown means: shown term greater than the
    announced term, or equal with shown version at least the announced version. A shown point with no term counts as
    unshown.

- [ ] **Step 1: Write the failing tests** in `AspenSearchEngineSuite`. The primary engine records its announcements
  through Task 4's fixture parameter; until Task 4 lands, read the term from the published point's user data and
  the version from `AspenNrtReaderManager.segmentInfos(reader).getVersion` on a reader of `index`, as `published`
  does in `AspenPrimaryEngineSuite`.
  - `atest("an announcement of the shown point is already shown: the replica's version equals the primary's")`: after
    `indexAndRefresh`, a new search engine returns `false` from `announced(term, publishedVersion)`, and its
    `beforeAspenRefresh` counter stays 0 after 300 ms.
  - `atest("an unshown announcement makes refreshNeeded true; refreshForAnnouncement shows it")`: the replica opens;
    the primary indexes 5 more and refreshes; `announced(term, newVersion)` is `true`; `refreshNeeded()` is `true`;
    after `refreshForAnnouncement()`, `waitUntil(10.seconds)(count(search) == 10)`; then `refreshNeeded()` is
    `false`.
  - `atest("refreshNeeded is false after a poll and turns true after the fallback interval")`: replica fixture with
    `settings = index.aspen.replica_fallback_poll_interval: 1s`; right after open, `refreshNeeded()` is `false`;
    `waitUntil(5.seconds)(search.refreshNeeded())`; after `maybeRefresh(search)`, `refreshNeeded()` is `false`.
  - `atest("an announcement during a poll in flight still leads to a poll that shows it")`: hold a poll with a latch
    in `beforeAspenRefresh` (started by `maybeRefresh` on another thread). The primary indexes and refreshes;
    `announced` is `true`; `refreshForAnnouncement()`; release the latch; `waitUntil(10.seconds)` the count shows the
    new documents.
  - `atest("a refresh that keeps its reader behind leaves the announcement unshown")`: set `keptBehind` to `() =>
    true`; announce an unshown point; `refreshForAnnouncement()`; wait for one more `beforeAspenRefresh` call;
    `refreshNeeded()` is still `true`.
  - Update the existing assertion `search.refreshNeeded() shouldBe true` in "the search engine shows the primary's
    published point" to `false`: it has just polled and nothing is announced.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenSearchEngineSuite'`. Expected: compile failure, then the new tests FAIL.
- [ ] **Step 3: Implement** the members above. Keep the announcement as one immutable `(term, version)` in an
  `AtomicReference`, updated by `updateAndGet` to the max. Update the class scaladoc paragraph on `refreshNeeded`
  ("always true" is no longer so) and describe announcements.
- [ ] **Step 4: Run** the suite. Expected: all PASS, the existing tests included.
- [ ] **Step 5: Commit** `feat: search engines refresh on announcements`.

### Task 3: The coalescing announcer

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenAnnouncer.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenAnnouncerSuite.scala`

**Interfaces:**
- Produces: `final class AspenAnnouncer(send: (Long, Long, () => Unit) => Unit)` with
  `def announce(primaryTerm: Long, version: Long): Unit`. `send` starts sending and calls its `() => Unit` exactly
  once when the send ends, on success or failure. While one is in flight, a later `announce` replaces the waiting
  one, which is sent when the one in flight ends. A `send` that throws counts as ended (log at debug). It never
  blocks and never throws.

- [ ] **Step 1: Write the failing tests** (plain `AnyFunSuite`):
  - `test("each announcement is sent when none is in flight")`: `send` completes at once; three announces send all
    three, in order.
  - `test("announcements made while one is in flight coalesce into the newest")`: `send` records each `(term,
    version, done)` without calling `done`. Announce (1, 1); announce (1, 2), (1, 3), (1, 4); only (1, 1) is sent.
    Call its `done`; exactly (1, 4) is sent next. Call that `done`; nothing more is sent.
  - `test("a send that throws counts as ended")`: the first `send` throws; the next announce is sent.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenAnnouncerSuite'`. Expected: compile failure.
- [ ] **Step 3: Implement** with one lock-guarded state (`inFlight: Boolean`, `waiting: Option[(Long, Long)]`),
  sending outside the lock.
- [ ] **Step 4: Run** the suite. Expected: PASS.
- [ ] **Step 5: Commit** `feat: coalescing announcer for published points`.

### Task 4: The primary engine announces each publish

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngine.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenEngineFactory.scala`
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/EngineFixture.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngineSuite.scala`

**Interfaces:**
- Consumes: `AspenAnnouncer`.
- Produces:
  - `AspenPrimaryEngine(config, warm, hasSearchCopy, announce: (Long, Long) => Unit = (_, _) => ())`.
  - `AspenEngineFactory(warm, hasSearchCopy, send: AspenEngineFactory.Send = AspenEngineFactory.NoSend)`, where
    `type Send = (ShardId, Long, Long, () => Unit) => Unit`. Each primary engine gets its own `AspenAnnouncer` over
    `send(shardId, _, _, _)`.
  - `EngineFixture.newEngine`/`openEngine` gain `announce: (Long, Long) => Unit = (_, _) => ()`, passed as a `send`
    that calls `announce` and then `done`.

- [ ] **Step 1: Write the failing tests** in `AspenPrimaryEngineSuite`, recording announcements in a queue:
  - `atest("each refresh that publishes announces the published point's term and version, once")`: with a search
    copy, index and refresh twice; two announcements. Each one's term is the fixture's term, and the last one's
    version equals `segmentInfos(reader).getVersion` of a reader on another directory (extend `published` to return
    the version).
  - `atest("a refresh with nothing new announces nothing")`: after one announced refresh, `refresh("test")` again;
    still one.
  - `atest("a primary without a search copy announces nothing")`: `hasSearchCopy = () => false`; refresh after a
    write; no announcement.
  - `atest("a failed publish announces nothing; its retry announces once it succeeds")`: `beforePublish` throws once;
    refresh: zero announcements; the next scheduled-style refresh (`maybeRefresh`): one.
  - `atest("the first publish, after translog recovery, is announced")`: `openEngine` then the first refresh; one
    announcement.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenPrimaryEngineSuite'`. Expected: compile failure, then FAIL.
- [ ] **Step 3: Implement.** In `Publishing`, the user-data callback stores `(term, infos.getVersion)` in a field
  cleared before each publish call (construction or `publisher.publish()`). After the call returns without throwing,
  if the field is set and `hasSearchCopy()`, call `announce(term, version)`. Update the class scaladoc and
  `AspenEngineFactory`'s.
- [ ] **Step 4: Run** `sbt 'testOnly *AspenPrimaryEngineSuite' 'testOnly *AspenSearchEngineSuite'`. Expected: PASS.
  Switch Task 2's tests to the fixture's `announce` where that is simpler.
- [ ] **Step 5: Commit** `feat: primary engines announce each publish`.

### Task 5: The published action, wiring and cluster tests

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/TransportAspenPublishedAction.scala`, holding
  `AspenPublishedRequest` and `object TransportAspenPublishedAction`.
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPlugin.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenReplicaSuite.scala`

**Interfaces:**
- Consumes: `AspenSearchEngine.announced`, `refreshForAnnouncement`; `AspenEngineFactory.Send`.
- Produces:
  - `final class AspenPublishedRequest(val shardId: ShardId, val primaryTerm: Long, val version: Long) extends
    ActionRequest`, with a `StreamInput` constructor, `writeTo`, and `validate` returning null. One class serves the
    local request and the node-level one.
  - `object TransportAspenPublishedAction` with `Name = "indices:internal/aspen/published"`,
    `TYPE: ActionType[ActionResponse.Empty]`, `NodeName = Name + "[n]"`, and a test hook
    `dropped: java.util.Set[String]` (concurrent) of index names whose received announcements are answered OK and
    ignored.
  - `TransportAspenPublishedAction @Inject() (transportService, actionFilters, clusterService, indicesService)`
    extends `TransportAction`. `doExecute` reads `clusterService.state()`, takes the shard's
    `assignedUnpromotableShards()` (none if the index or shard is missing), sends one `NodeName` request per distinct
    node (`TransportService.sendRequest`, empty response), and responds at once without waiting for replies; each
    failed send is logged at debug. Its constructor registers the `NodeName` handler on the `REFRESH` executor. The
    handler answers OK and ignores the announcement when the index is in `dropped`, when the shard is missing, or
    when its engine is not an `AspenSearchEngine`. Otherwise, if `engine.announced(term, version)`: when
    `shard.isSearchIdle` it calls `shard.scheduledRefresh(ActionListener.noop())`, else
    `engine.refreshForAnnouncement()`. It answers OK in every case.
  - `AspenPlugin`: `createComponents` keeps `services.client()`; `engineFactory`'s `send` executes `TYPE` with an
    `AspenPublishedRequest` through it, with a listener that logs a failure at debug and calls `done` on either
    outcome (`done` is also called if `client` is not yet set). `getActions` adds
    `new ActionHandler(TransportAspenPublishedAction.TYPE, classOf[TransportAspenPublishedAction])`.

- [ ] **Step 1: Write the failing tests** in `AspenReplicaSuite`. Each counts the replica's Aspen polls by setting
  `searchEngineOn(...).beforeAspenRefresh` to increment a counter, and removes its index from `dropped` in a
  `finally`.
  - `atest("a replica shows a new document pushed by the primary, with no poll of its own")`: index with 1 replica,
    `refresh_interval: 1s`, `replica_fallback_poll_interval: 1h`; `put` with no refresh;
    `eventually(10.seconds)(foundOn(replica, "a") == 1)` is true.
  - `atest("a replica of an index with no writes does not poll Aspen")`: same settings; after `settled`, reset the
    counter, sleep 5 s; the counter is 0.
  - `atest("a search-idle replica does not poll on a push, and its next search finds the document")`: settings plus
    `index.search.idle.after: 1s`; wait until the replica is search-idle; reset the counter; `put`;
    `eventually(30.seconds)(shownByEngine(primary, "a"))`; sleep 2 s; the counter is 0; `foundOn(replica, "a")` is
    1.
  - `atest("with announcements dropped, a replica catches up at its fallback poll")`: `refresh_interval: 1s`,
    `replica_fallback_poll_interval: 2s`, index name in `dropped`; `put`; `eventually(15.seconds)` the replica finds
    it.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenReplicaSuite -- -z "push"'` (and the others by name). Expected: compile
  failure for `dropped`, then the first and third tests FAIL.
- [ ] **Step 3: Implement** the action and the plugin wiring above. Update `AspenPlugin.getActions`'s scaladoc.
- [ ] **Step 4: Run** `sbt 'testOnly *AspenReplicaSuite'`. Expected: all PASS, "Review Focus 4" and "without an
  explicit refresh, a replica shows new documents within 5 refresh intervals" included.
- [ ] **Step 5: Commit** `feat: push published points to search replicas`.

### Task 6: Full verification and documentation

**Files:**
- Modify: `docs/Design.md`, `docs/superpowers/specs/2026-12-21-pushed-refreshes-design.md` (Status), `Todo.txt`

- [ ] **Step 1: Run** `sbt test`. Expected: all suites PASS. Investigate any failure (superpowers:systematic-debugging)
  before going on.
- [ ] **Step 2: Run** `sbt pluginZip && scripts/check-plugin-loads.sh ../elasticsearch`. Expected: the plugin loads,
  with no jar hell or entitlement error.
- [ ] **Step 3: Run** `scripts/check-plugin-aspen.sh ../elasticsearch ../aspen`. Expected: passes, both nodes finding
  every document of the replicated index.
- [ ] **Step 4: Update `docs/Design.md`:**
  - the Status line;
  - the comparison table row "replicas see refreshes" (pushed after each publish, with a 30 s fallback poll);
  - the "Primary engine" paragraph (announcing after a publish, coalesced, only with a search copy);
  - the "Search engine" paragraph (`refreshNeeded`, announcements, the idle path through `scheduledRefresh`, the
    inactive-shard known limit);
  - the settings list (`index.aspen.replica_fallback_poll_interval`);
  - the "Known limits" entry on replica lag (now a round trip; the fallback bound for a lost message).

  Set the spec's Status to implemented.
- [ ] **Step 5: Update `Todo.txt`:** remove item 1 and renumber. Add, after the current items, "Group-wide search
  idling":
  - Gap: a primary with search copies refreshes on schedule even when no copy is searched, writing small segments
    and publishing for nobody; and inactive replicas refresh on each announcement even when search-idle.
  - Fix: let the primary idle while no copy is searched (replicas report search activity, or a waking replica asks
    the primary to refresh), and keep replicas active while announcements arrive.
  - Needs from lucene-aspen: nothing expected. Needs from the fork: nothing expected.
- [ ] **Step 6: Commit** `docs: pushed refreshes implemented`.
- [ ] **Step 7:** Request a code review of the whole change (superpowers:requesting-code-review), and address its
  findings before reporting done.
