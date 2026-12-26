# Group-Wide Search Idling Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** While no copy of an Aspen shard is searched, its primary skips scheduled refreshes; the first search on a
replica after that wakes the primary and waits for fresh data.

**Architecture:** The primary engine asks each search copy to agree to be held back (`internal:aspen/hold_back`) and
idles only once all have. A copy that agrees is *held*: its next search or scheduled refresh first wakes the primary
(`internal:aspen/wake`), which drops the consent, refreshes and publishes, and then polls. Each side's bookkeeping is a
small class of its own, tested without a cluster; the actions carry it between nodes.

**Tech Stack:** Scala 3, Elasticsearch 9.7.0-SNAPSHOT (fork branch `lucene-on-aspen`, unchanged), lucene-aspen
(unchanged), ScalaTest via `sbt`.

**Spec:** `docs/superpowers/specs/2026-12-25-group-wide-search-idling-design.md`

## Global Constraints

- No fork change, no lucene-aspen change, no reflection, no copied server code, nothing from `x-pack/`.
- Actions `internal:aspen/hold_back` and `internal:aspen/wake`, node-level handlers with the suffix `[n]`, run in the
  node's system context (stashed thread context, `markAsSystemContext`), as `internal:aspen/published` is.
- Timeouts: an ask 10 s; a wake 30 s; a recovery's wake 10 s. A failed wake is retried after
  `AspenSearchEngine.RetryDelay` (1 s).
- Scheduled refreshes, refresh-pool and transport threads never wait on the network. Failures of asks and wakes are
  logged at debug and never fail a shard.
- Indices with an explicit `index.refresh_interval` ask nobody and wake nobody.
- Invariant: *if the primary counts a copy's consent, that copy is held.* When in doubt, refuse.
- Code under `io.github.aspen_ddp.lucene.elasticsearch` (main: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/`,
  tests: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/`; paths below are relative to these). Scala 3 quiet
  syntax, scaladoc on each new class and method in the project's style, lines of at most 120 characters.
- Commits on `main`, ending with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`.
- One suite: `sbt 'testOnly *SuiteName -- -z "substring"'`; everything: `sbt test`.

## Review Focus

1. The primary's node dies while the group idles: after failover a search finds every acknowledged write (Task 3).
2. Several searches at once wake a held replica: all complete, each with the writes (Task 3).
3. An index is deleted while its replica's wake keeps failing: the deletion completes and retries stop (Task 3; the
   engine's part in Task 2).
4. `index.refresh_interval` is set explicitly while the group idles: scheduled refreshes resume and the replica shows
   the held-back writes unsearched (Task 3).
5. `index.search.idle.after: 0`, where every copy is always idle: each search still finds what was written before it
   (Task 3).

---

### Task 1: The primary asks, and idles once every copy consents

**Files:**
- Create: `AspenHoldBack.scala`
- Modify: `AspenSearchCopies.scala`, `AspenPrimaryEngine.scala`, `AspenEngineFactory.scala`
- Test: create `AspenHoldBackSuite.scala`; modify `AspenSearchCopiesSuite.scala`, `AspenPrimaryEngineSuite.scala`,
  `EngineFixture.scala`

**Interfaces:**
- Produces:
  ```scala
  enum HoldBackAnswer:
    case Consent
    case Refuse(askAgainIn: FiniteDuration)   // a failed ask is Refuse(Duration.Zero)

  /** Per primary engine; thread-safe; never blocks */
  final class AspenHoldBack(ask: (String, HoldBackAnswer => Unit) => Unit, nanoTime: () => Long = () => System.nanoTime):
    def allHeld(copies: Set[String]): Boolean   // allocation ids; asks those neither counted, in flight nor refused until later
    def woken(copy: String): Unit               // drops its consent, voids its ask in flight

  // AspenSearchCopies
  def assigned(state: ClusterState, shardId: ShardId): Option[Seq[ShardRouting]]  // None: shard missing from the state
  // AspenPrimaryEngine
  final case class PublishedPoint(primaryTerm: Long, version: Long)   // in object AspenPrimaryEngine
  def wake(copy: String): PublishedPoint
  // AspenEngineFactory
  type Ask = (ShardId, String, HoldBackAnswer => Unit) => Unit        // default NoAsk: Refuse(Duration.Zero)
  ```
- `AspenPrimaryEngine` and `AspenEngineFactory` replace `hasSearchCopy` by `searchCopies: () => Option[Set[String]]`
  (the factory's takes a `ShardId`), default `None`; "has a search copy" is `searchCopies().forall(_.nonEmpty)`.
  `EngineFixture.newEngine`/`openEngine` keep their `hasSearchCopy` parameter, mapped to `Some(Set("copy"))` or
  `Some(Set.empty)`, and gain `ask: (String, HoldBackAnswer => Unit) => Unit`, defaulting to a refusal.

- [ ] **Step 1: Write the failing tests**
  - `AspenHoldBackSuite`, with a fake clock and an `ask` that records its callbacks:
    - `"no copies: all held, nobody asked"`: `allHeld(Set.empty) shouldBe true`.
    - `"each copy is asked once, and all are held once every one consents"`: two calls with `Set("a", "b")` are false
      and ask `a` and `b` once each; after `a`'s consent false; after `b`'s true, and stays true asking nothing more.
    - `"a refusal is not asked again before its delay"`: after `Refuse(10.seconds)`, no ask at 9 s, one at 10 s.
    - `"a failed ask is asked again at the next call"`: `Refuse(Duration.Zero)`, then the next call asks.
    - `"an ask that throws counts as a failed one"`: `allHeld` returns false without throwing, and the next call asks.
    - `"a wake drops the consent"`: consent, `woken("a")`, then `allHeld(Set("a"))` is false and asks.
    - `"a consent to an ask overtaken by a wake is ignored"`: ask, `woken("a")`, then the old callback consents:
      `allHeld(Set("a"))` is false, and a new ask is made.
    - `"a new copy is asked; a copy gone and back is asked again"`.
    - `"an ask answered twice counts its first answer"`.
  - `AspenSearchCopiesSuite`: `assigned` is `None` for a missing index, empty with only an unassigned copy, and holds
    the target's allocation id as well as the source's for a relocating copy.
  - `AspenPrimaryEngineSuite` (replacing `"a primary with a search copy never skips…"` and `"…one with a search copy
    never does"`):
    - `"a primary with a search copy allows search-idle only once it consents"`.
    - `"a consent survives a publish"`: consent, index, `refresh`, `allowSearchIdleOptimization() shouldBe true`.
    - `"a primary of an index with an explicit refresh interval asks nobody"`: false, no ask recorded.
    - `"a shard missing from the cluster state never idles and asks nobody"`.
    - `"a wake drops the copy's consent, publishes, and answers the published point"`: the answer equals the last
      announced (term, version); a reader opened on the index finds the document.
    - `"a wake with nothing new answers the last published point"`.
    - `"a wake whose publish fails fails, and the next succeeds"`: make `beforePublish` throw once;
      `intercept[IllegalStateException]`.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenHoldBackSuite *AspenSearchCopiesSuite *AspenPrimaryEngineSuite'`. Expected:
  does not compile (`AspenHoldBack` not found).
- [ ] **Step 3: Implement `AspenHoldBack`.** Per copy, under one lock: counted / asking(id) / refused until. Each ask has
  a fresh id, and an answer counts only if the copy is still asking with that id; `woken` removes the copy's state.
  `allHeld` drops the state of copies not in `copies`. Call `ask` outside the lock.
- [ ] **Step 4: Implement `AspenSearchCopies.assigned`** (from `assignedUnpromotableShards`) and define `exist` by it.
- [ ] **Step 5: Implement the engine's side.** `allowSearchIdleOptimization()` in the order of the spec's list (no copy:
  true; explicit interval, `engineConfig.getIndexSettings.isExplicitRefresh`: false; missing: false; else `allHeld`).
  `Publishing` keeps the last point published, set only once its publish succeeded. `wake`: `holdBack.woken(copy)`
  **first**, then `refresh("search-replica-wake")`, then fail `IllegalStateException` unless `publishing.published`,
  then return the last point. `AspenEngineFactory` builds one `AspenHoldBack` per primary engine. Update the plugin's
  construction of the factory to `searchCopies` with `AspenSearchCopies.assigned`, leaving `ask` at its default.
- [ ] **Step 6: Run** the command of Step 2. Expected: PASS. Then `sbt 'testOnly *AspenReplicaSuite'`: PASS unchanged, as
  the default ask always refuses.
- [ ] **Step 7: Commit** `feat: a primary may idle once its search copies agree`.

### Task 2: A held replica wakes its primary before it polls

**Files:**
- Create: `AspenHold.scala`
- Modify: `AspenSearchEngine.scala`, `AspenEngineFactory.scala`
- Test: create `AspenHoldSuite.scala`; modify `AspenSearchEngineSuite.scala`, `EngineFixture.scala`

**Interfaces:**
- Consumes: `AspenPrimaryEngine.PublishedPoint`, `AspenPrimaryEngine.wake` (Task 1).
- Produces:
  ```scala
  /** Whether an engine is held, and its wake under way; thread-safe */
  final class AspenHold:
    def held: Boolean
    def mark(): Option[Long]              // None while a wake is under way; else held, and a ticket
    def confirms(ticket: Long): Boolean   // still held, no wake begun since `mark`
    def beginWake(): Boolean              // false if one is under way, or not held
    def endWake(): Unit                   // the wake succeeded: no longer held

  // AspenSearchEngine
  def holdBack(allocationId: String): Option[Long]   // hold.mark(), keeping the id; None on a handed-off primary's engine
  def holdConfirmed(ticket: Long): Boolean
  def held: Boolean
  // AspenEngineFactory
  type WakePrimary = (ShardId, String) => Future[PublishedPoint]   // allocation id; default NoWakePrimary fails
  ```
- `AspenSearchEngine` gains the constructor parameter `wakePrimary: AspenEngineFactory.WakePrimary`, called with the
  allocation id last given to `holdBack` (`EngineConfig` carries none); `EngineFixture.newSearchEngine` gains it too.

- [ ] **Step 1: Write the failing tests**
  - `AspenHoldSuite`: `"mark holds, and is confirmed until a wake begins"`; `"no mark while a wake is under way"`;
    `"a mark made before a wake that has ended is not confirmed"`; `"one wake at a time"`; `"a wake that has not
    succeeded keeps it held"`.
  - `AspenSearchEngineSuite`, on `onPair`, `wakePrimary` calling the primary fixture engine's `wake`, or a promise:
    - `"a held replica needs a refresh"`: `refreshNeeded()` false, then true after `holdBack("copy")`.
    - `"maybeRefresh on a held replica wakes the primary, then shows its unrefreshed writes"`: index without a refresh;
      after `maybeRefresh` completes, `count(search)` includes it, one wake was made and `held` is false.
    - `"maybeRefresh on a held replica does not block"`: with an uncompleted promise it returns, its listener not done.
    - `"maybeRefresh calls during a wake share it"`: two calls, one wake; both listeners complete once it succeeds.
    - `"refresh on a held replica polls without waking, and completes no waiting search"`: with a `RefreshListeners`
      wired as in `"a refresh that fails or keeps its reader behind…"`: `holdBack("copy")`, add a listener, publish from the
      primary, `refresh("test")`: `count` rises, the listener has not fired and `held` is true. After `maybeRefresh`
      it fires.
    - `"an ask during a wake is refused, and one overtaken by a wake is not confirmed"`.
    - `"a failed wake keeps the replica held and is retried until it succeeds"`: fail twice, then succeed: the waiting
      listener fires, with the write shown, within 30 s.
    - `"a poll that fails after a wake leaves the point unshown"`: `beforeAspenRefresh` throws once:
      `announcementUnshown` is true, `held` false; the next `maybeRefresh` shows it without a second wake.
    - `"closing during a wake ends its listeners and retries"`: the `maybeRefresh` listener completes; no wake begins
      within 3 s of the close.
    - `"a replica never looks inactive"`: `System.nanoTime() - search.getLastWriteNanos should be < 1.second.toNanos`,
      over a second after opening.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenHoldSuite *AspenSearchEngineSuite'`. Expected: does not compile.
- [ ] **Step 3: Implement `AspenHold`** with one lock and a count of wakes begun, which is the ticket.
- [ ] **Step 4: Implement the engine's side.**
  - `refreshNeeded`: also true while held. `getLastWriteNanos`: `System.nanoTime()`.
  - `maybeRefresh`: not held, as today. Held: keep the listener and, if `beginWake()`, call `wakePrimary`. On success:
    `endWake()`, `announced(term, version)`, then a blocking refresh of source `wake` on the refresh pool, then complete
    the listeners. Do not run it through `queueRefresh`, whose guard would leave the listeners with no refresh of their
    own to follow. On failure: complete the listeners kept so far with an unchanged result, and schedule the next
    attempt after `RetryDelay`; the wake stays under way. Stop once the engine is closed.
  - `poll`: read `hold.held` after taking `location` and before `beforeAspenRefresh`. If held, `showingLocation` is the
    last location a refresh covered, kept in a new field that only polls not held advance. This order matters: a hold
    marked later hands out a later location, and a wake that ended earlier has published what this poll reads.
- [ ] **Step 5: Run** the command of Step 2. Expected: PASS. Then `sbt 'testOnly *AspenReplicaSuite'`: PASS.
- [ ] **Step 6: Commit** `feat: a held search replica wakes its primary`.

### Task 3: The two actions, wired between nodes

**Files:**
- Create: `TransportAspenHoldBackAction.scala`, `TransportAspenWakeAction.scala`, `AspenPrimaries.scala`
- Modify: `TransportAspenFlushAction.scala` (use `AspenPrimaries`), `AspenPlugin.scala` (`getActions`, `engineFactory`)
- Test: create `AspenGroupIdleSuite.scala`; modify `AspenReplicaSuite.scala`

**Interfaces:**
- Consumes: everything produced by Tasks 1 and 2.
- Produces:
  ```scala
  object AspenPrimaries:
    /** The node of `shardId`'s active primary in `state`, as TransportAspenFlushAction finds it today */
    def activeNode(state: ClusterState, shardId: ShardId): Option[DiscoveryNode]
  final class AspenHoldBackRequest(val shardId: ShardId, val allocationId: String) extends ActionRequest
  final class AspenHoldBackResponse(val answer: HoldBackAnswer) extends ActionResponse
  final class AspenWakeRequest(val shardId: ShardId, val allocationId: String, val timeout: TimeValue) extends ActionRequest
  final class AspenWakeResponse(val point: PublishedPoint) extends ActionResponse
  // each action's object: Name, TYPE, NodeName; and for tests, as TransportAspenPublishedAction.dropped:
  // TransportAspenHoldBackAction.failing, TransportAspenWakeAction.failing: java.util.Set[String]   (index names)
  // TransportAspenWakeAction.Timeout = 30 s, TransportAspenHoldBackAction.Timeout = 10 s
  ```

- [ ] **Step 1: Write the failing tests** in `AspenGroupIdleSuite` (built as `AspenReplicaSuite` is; move the helpers
  both need, such as `putHeldBack` and `idlePrimary`, to `AspenClusterOps`). Indices use the default refresh interval
  and `index.search.idle.after: 1s` unless said. "Held back" is asserted with `putHeldBack`, once `eventually` every
  replica's engine is `held`. Index names are unique where a `failing` set is used.
  - `"with one replica unsearched, the primary holds writes back; the replica's next search finds them"`: the first
    `foundOn` is 1, not an eventual one.
  - `"with two replicas likewise, and each finds them"`.
  - `"one searched replica of two keeps the primary refreshing"`: search one every 200 ms, `put`, and the primary shows
    the write within two intervals.
  - `"a searched primary asks nobody"`: search it every 200 ms for two intervals while writing: no replica is `held`.
  - `"can_match does not skip a held replica"`: a `range` query on a `long` field beyond every published value, with
    `setPreFilterShardSize(1)`, finds the held-back document.
  - `"an explicit _refresh of a held group, then more writes: the next search finds them"`.
  - `"asks failing: the primary keeps refreshing"`.
  - `"wakes failing: a search waits, and finds the writes once they succeed"`: the search is not done after 3 s, then
    completes with 1 hit within 10 s of the index leaving `failing`.
  - `"an inactive replica does not poll on an announcement"`: call `flushOnIdle(0)` on the replica's `IndexShard`; it
    stays `isActive`; put and flush, and `countPolls` stays 0 for 2 s.
  - `"a separated index idles, and its replica's search finds the writes"`: settings as `AspenSeparatedSuite` creates.
  - `"the primary relocated from an idle group: a search finds the writes"`.
  - Review Focus 1: `"the primary's node lost while the group idles: a search finds every acknowledged write"`.
  - Review Focus 2: `"ten searches at once on a held replica all find the writes"`.
  - Review Focus 3: `"deleting an index whose replica's wake keeps failing completes"`: within 30 s, with a search
    waiting, which ends (failed or not).
  - Review Focus 4: `"an explicit refresh interval set on an idle group resumes its refreshes"`: set `1s`; the replica
    shows the write, read with `shownByEngine`, within 10 s, unsearched.
  - Review Focus 5: `"with index.search.idle.after 0, each search finds what was written before it"`: 5 rounds of put,
    wait of one interval plus 1 s, `foundOn` is 1.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenGroupIdleSuite'`. Expected: does not compile (`failing` not found).
- [ ] **Step 3: Implement `AspenPrimaries`** by extraction, and `TransportAspenHoldBackAction`.
  - On the primary's node: refuse if this node's copy, as an `IndexShard`, is not search-idle, for
    `index.search.idle.after` less its `searchIdleTime` (at least zero). Otherwise send to the node of the assigned
    unpromotable copy with that allocation id; no such copy fails.
  - On the replica's node, on the refresh pool: check the allocation id, an `AspenSearchEngine`, and `isSearchIdle` (a
    refusal carries the delay, as above). Then `holdBack(allocationId)`; `None` refuses with zero delay. Then
    `shard.scheduledRefresh`, and in its listener consent only if `hasRefreshPending && isSearchIdle &&
    engine.holdConfirmed(ticket)`. Every other outcome, exceptions included, is `Refuse(Duration.Zero)`.
- [ ] **Step 4: Implement `TransportAspenWakeAction`**, shaped as `TransportAspenFlushAction`: the primary's node by
  `AspenPrimaries.activeNode`, `request.timeout` on the send, the handler on the refresh pool, refusing a copy that is
  not the started primary with an `AspenPrimaryEngine`, then `engine.wake(allocationId)`.
- [ ] **Step 5: Wire both in `AspenPlugin`**: register the handlers, and pass `ask` (a failure is
  `Refuse(Duration.Zero)`, logged at debug) and `wakePrimary` to the factory, factoring the repeated system-context
  execution into one private method.
- [ ] **Step 6: Run** `sbt 'testOnly *AspenGroupIdleSuite'`. Expected: PASS.
- [ ] **Step 7: Adapt `AspenReplicaSuite`.** `"Review Focus 4: a search-idle replica…"` and `"a search-idle replica does
  not poll on a push…"` wait for the idle primary's scheduled publish, which no longer comes: publish with a flush
  (`prepareFlush`) after the put, keeping every other assertion. Run `sbt 'testOnly *AspenReplicaSuite
  *AspenSeparatedSuite *AspenMoveSuite *AspenHotTierSuite'`. Expected: PASS. A test failing because it relied on an
  unsearched primary refreshing is changed likewise; any other failure is a bug to fix.
- [ ] **Step 8: Commit** `feat: Aspen shards go search-idle as a group`.

### Task 4: A recovering replica wakes the primary first

**Files:**
- Modify: `TransportAspenReplicaRecoveryAction.scala`
- Test: `AspenGroupIdleSuite.scala`

**Interfaces:**
- Consumes: `TransportAspenWakeAction.TYPE`, `AspenWakeRequest`, `TransportAspenWakeAction.failing`,
  `AspenSearchEngine.holdBack(allocationId)`.
- Produces: `TransportAspenReplicaRecoveryAction.WakeTimeout: TimeValue` = 10 s.

- [ ] **Step 1: Write the failing tests** in `AspenGroupIdleSuite`:
  - `"a second replica of an idle group finds the held-back writes at its first search"`: hold a write back with one
    replica, `setReplicas(2)`, then the new replica's first `foundOn` is 1. To be sure the wake did it, compare the new
    engine as it opens: its `getMaxSeqNo` right after green is the held-back write's.
  - `"a replica recovers though its wake fails, and catches up"`: the index in `TransportAspenWakeAction.failing`: green
    within 30 s, the new engine `held`; removed from `failing`, `foundOn` is 1 within 15 s.
  - `"a replica of an index with an explicit refresh interval recovers without a wake"`: the index in `failing`, green,
    and the new engine is not `held`.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenGroupIdleSuite -- -z "replica"'`. Expected: the first two FAIL.
- [ ] **Step 3: Implement.** After `ensureRecoveryNotCancelled` and **before** `serveFirstWait.beforeServing`, unless the
  index's refresh interval is explicit, execute a wake with the shard's allocation id and `WakeTimeout`, through the
  node client in the system context, holding no thread. Continue on the generic pool either way, a failure logged at
  debug. If it failed, call `holdBack` with that id on the shard's `AspenSearchEngine` right after
  `openEngineAndSkipTranslogRecovery`.
- [ ] **Step 4: Run** `sbt 'testOnly *AspenGroupIdleSuite *AspenReplicaSuite *AspenHotTierSuite
  *AspenServeFirstWaitSuite'`. Expected: PASS.
- [ ] **Step 5: Commit** `feat: a recovering replica wakes an idle primary`.

### Task 5: Documentation and the full run

**Files:**
- Modify: `docs/Design.md`, `Todo.txt`, the spec's status line, and `README.md` if it mentions search idling

- [ ] **Step 1: Update `docs/Design.md`**: the status paragraph; "Primary engine" (consent, wake, last published point);
  "Pushed refreshes" (held replicas, polls that cover nothing while held); the search replica recovery; "Testing"; and
  under "Key trade-offs", remove the two lifted limits, state the explicit-interval behaviour as intended, and add the
  spec's "Behaviour to document": the idle default and its opt-out, the reads that do not wait, `too_many_listeners`,
  and a search sharing a wake under way.
- [ ] **Step 2: Remove the item from `Todo.txt`**, saying in its place that no item is scheduled, and point to
  `Backlog.txt`. Fix each mention of group-wide idling as future work: `grep -rn "roup-wide" docs/Design.md src`.
- [ ] **Step 3: Run** `sbt test`. Expected: every suite passes. Then `sbt pluginZip` and
  `scripts/check-plugin-loads.sh ../elasticsearch`. Expected: the plugin loads, with no jar hell or entitlement error.
- [ ] **Step 4: Set the spec's status** to implemented, with the commit range, correcting it where the code differs.
- [ ] **Step 5: Commit** `docs: group-wide search idling implemented`.
