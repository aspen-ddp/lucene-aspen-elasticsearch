# Search-idle primaries without search copies Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** an Aspen primary whose shard has no assigned search copy allows Elasticsearch's search-idle optimisation, so a
written but unsearched primary stops refreshing (and publishing) every interval.

**Architecture:** `AspenPrimaryEngine.allowSearchIdleOptimization()` returns the negation of a `() => Boolean` "has an
assigned search copy" given by `AspenEngineFactory`, which builds it per shard from a `ShardId => Boolean`. The plugin
supplies that function from its `ClusterService`'s applied state through a new `AspenSearchCopies.exist`. Everything
else (skipping, pending location, waking on search) is `IndexShard.scheduledRefresh`, unchanged.

**Tech Stack:** Scala 3, Elasticsearch fork 9.7.0-SNAPSHOT, ScalaTest, the project's `TestCluster`.

**Spec:** `docs/superpowers/specs/2026-12-20-search-idle-primaries-design.md`

## Global Constraints

- No fork change, no reflection, no copied server code; nothing under `x-pack` read for code.
- Crash-only: nothing to release on close.
- Defaults keep today's behaviour: any path without a cluster state (unit fixtures, a shard missing from the state)
  answers "has a search copy", so the primary keeps refreshing.
- Code under `io.github.aspen_ddp.lucene.elasticsearch`; Scala 3 quiet syntax, indented if/then/else.
- Commits on `main`, ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. A replica added while the primary is idle with unshown writes shows them without an explicit refresh (Task 2 test).
2. Replicas removed again: the primary idles again from its next scheduled refresh (Task 2 test).
3. A `refresh=wait_for` write to an idle primary without replicas completes promptly and is searchable (Task 2 test).
4. An idle primary with unshown writes relocated to another node: the target finds them (its hand-off flushes and
   publishes) (Task 2 test).
5. A shard whose index is not (or no longer) in the applied state answers "has a search copy" (Task 1 test).

---

### Task 1: The engine asks whether its shard has a search copy

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenSearchCopies.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngine.scala:49` (constructor),
  `:302-306` (`allowSearchIdleOptimization` and its scaladoc)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenEngineFactory.scala` (constructor, scaladoc,
  `newPrimaryEngine`)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPlugin.scala:46` (`engineFactory`),
  `createComponents` (keep the `ClusterService`)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngineSuite.scala:93-97`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/EngineFixture.scala:136` (pass the predicate through)

**Interfaces:**
- Produces: `object AspenSearchCopies { def exist(state: ClusterState, shardId: ShardId): Boolean }` — true if the
  shard's `IndexShardRoutingTable.assignedUnpromotableShards()` is non-empty, or if the index or shard is not in
  `state` (looked up with `state.globalRoutingTable().indexRouting(state.metadata(), shardId.getIndex)`).
- Produces: `final class AspenPrimaryEngine(config: EngineConfig, warm: AspenPrimaryEngine.Warm = Prewarm.warm,
  hasSearchCopy: () => Boolean = () => true)`.
- Produces: `final class AspenEngineFactory(warm: AspenPrimaryEngine.Warm = Prewarm.warm,
  hasSearchCopy: ShardId => Boolean = _ => true)`; `newPrimaryEngine` passes `() => hasSearchCopy(config.getShardId)`.
- Produces: `EngineFixture.openEngine(..., hasSearchCopy: () => Boolean = () => true)` (add the parameter to whatever
  method builds the primary through `AspenEngineFactory(warm)`, as `_ => hasSearchCopy()`).

- [ ] **Step 1: Write the failing tests** (replace the test at `AspenPrimaryEngineSuite.scala:93-97`)

```scala
atest("a primary without a search copy allows search-idle; one with a search copy never does"):
  onShard(): (_, _, fixture) =>
    var copy = false
    val engine = fixture.openEngine(hasSearchCopy = () => copy)
    try
      engine.allowSearchIdleOptimization() shouldBe true
      copy = true
      engine.allowSearchIdleOptimization() shouldBe false
      copy = false
      engine.allowSearchIdleOptimization() shouldBe true
    finally engine.close()

atest("a shard missing from the cluster state counts as having a search copy"):
  AspenSearchCopies.exist(ClusterState.EMPTY_STATE, new ShardId("missing", "_na_", 0)) shouldBe true
```

Also keep one assertion that the default (`fixture.openEngine()`) answers `false`.

- [ ] **Step 2: Run them to see them fail**

Run: `sbt 'testOnly *AspenPrimaryEngineSuite -- -z "search"'`
Expected: compile failure (no `hasSearchCopy`, no `AspenSearchCopies`).

- [ ] **Step 3: Implement**

`AspenSearchCopies.exist` as in Interfaces, with a scaladoc saying why assigned copies only (an unassigned replica
reads nothing), why initializing ones count (a recovering replica wakes the primary), and why a missing shard is
`true` (the safe side). `allowSearchIdleOptimization()` returns `!hasSearchCopy()`; rewrite its scaladoc: search
replicas show only what the primary publishes, so with any assigned it never idles; without, Elasticsearch's own
search-idle applies (skipped scheduled refreshes, a refresh at the next search, `wait_for` or explicit refresh; a
publish waiting to be retried waits with them). In `AspenPlugin`: a `@volatile private var clusterService:
ClusterService` set first thing in `createComponents`, and `engineFactory = AspenEngineFactory(Prewarm.warm,
id => AspenSearchCopies.exist(clusterService.state(), id))` (createComponents runs before any `getEngineFactory`).

- [ ] **Step 4: Run the suite**

Run: `sbt 'testOnly *AspenPrimaryEngineSuite *AspenEngineSwapSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/{AspenSearchCopies,AspenPrimaryEngine,AspenEngineFactory,AspenPlugin}.scala src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/{AspenPrimaryEngineSuite,EngineFixture}.scala
git commit -m "feat: search-idle primaries without search copies"
```

### Task 2: Cluster behaviour, and the docs

**Files:**
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenReplicaSuite.scala` (new tests beside
  "Review Focus 4", using its helpers `aspen`, `put`, `foundOn`, `shardOn`, `shownByEngine`, `primaryNode`,
  `setReplicas`, `eventually`, `settled`)
- Modify: `docs/Design.md` (primary engine paragraph, ~line 149; "Known limits", ~line 1028), `Todo.txt` (remove
  item 1, renumber), spec status line (`implemented`)

**Interfaces:**
- Consumes: Task 1's wiring, through the plugin.

Each test creates `aspen(0, "index.search.idle.after" -> "1s")` (default 1 s refresh) and first waits
`eventually(30.seconds)(shardOn(cluster, primary, "aspen").isSearchIdle)`.

- [ ] **Step 1: Write the tests**

- `"a search-idle primary without replicas skips scheduled refreshes; its next search shows the writes"`: put `a`;
  `Thread.sleep(3000)`; `shownByEngine(primary, "a") shouldBe false`; `shardOn(...).hasRefreshPending shouldBe true`;
  `foundOn(primary, "a") shouldBe 1`.
- `"a replica added to a search-idle primary shows the writes made while it idled"` (3 nodes): put `a`, sleep 3 s,
  `shownByEngine(primary, "a") shouldBe false`; `setReplicas(1)`; on the replica node,
  `eventually(30.seconds)(foundOn(replica, "a") == 1) shouldBe true` with no explicit refresh.
- `"removing the replicas lets the primary idle again"`: start with 1 replica, then `setReplicas(0)`, `settled`;
  wait for idle, put `b`, sleep 3 s, `shownByEngine(primary, "b") shouldBe false`.
- `"a wait_for write to a search-idle primary without replicas completes and is found"`: `put(..., "c",
  RefreshPolicy.WAIT_UNTIL)` returns within the default timeout; `shownByEngine(primary, "c") shouldBe true`.
- `"a search-idle primary relocated with unshown writes: the target finds them"` (2 nodes): put `d`, sleep 3 s,
  `shownByEngine shouldBe false`; move the primary with `index.routing.allocation.exclude._name` set to its node's
  name, `settled`; `foundOn(newPrimary, "d") shouldBe 1`.

- [ ] **Step 2: Run them**

Run: `sbt 'testOnly *AspenReplicaSuite'`
Expected: all pass, "Review Focus 4" included (a primary with a replica still refreshes on schedule). To see the new
tests guard something, flip `allowSearchIdleOptimization` back to `false` locally: the first and third fail; restore.

- [ ] **Step 3: Update the docs**

`docs/Design.md`: replace "The primary never skips a scheduled refresh for search idleness ..." with the new rule
(idles only without an assigned search copy, read from the applied cluster state; a replica added wakes it within an
interval; the trade-off of one application's lag); in "Known limits" replace "The primary opts out of search-idle"
with: a primary with search replicas never idles (until item 3's pushed refreshes). Remove item 1 from `Todo.txt` and
renumber the rest (item 3's "connect them as for item 1" now says "as the search-idle check does, through the cluster
state"). Set the spec's status to implemented.

- [ ] **Step 4: Run the whole suite**

Run: `sbt test`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenReplicaSuite.scala docs/Design.md Todo.txt docs/superpowers/specs/2026-12-20-search-idle-primaries-design.md
git commit -m "test: search-idle primaries in a cluster, docs"
```
