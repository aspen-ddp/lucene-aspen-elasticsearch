# Flush Before a Primary Relocation Freezes Writes: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The source of a copy-free primary relocation flushes, refreshes and publishes once before
`IndexShard.relocated` blocks operations, so the flush under the block has little left to do.

**Architecture:** A new `AspenPrimaryEngine.prepareForRelocation()` (non-forced flush, refresh) is called from
`TransportAspenPrimaryRelocationAction.start` just before `relocated`. `prepareForHandoff` keeps its forced flush and
publish check under the block. The action records each phase's duration, logs them at debug, and hands them to a test
hook used to measure the write pause before and after.

**Tech Stack:** Scala 3, Elasticsearch 9.7.0-SNAPSHOT (fork `lucene-on-aspen`), lucene-aspen, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-20-flush-before-relocation-design.md`

## Global Constraints

- No fork change, no lucene-aspen change.
- Code under `io.github.aspen_ddp.lucene.elasticsearch`; Scala 3 quiet syntax, indented if/then/else.
- Abort and failure behaviour of `docs/Design.md`, "Aborted relocations and failover", unchanged: a failure before the
  swap aborts the relocation and the source keeps its writer.
- `prepareForHandoff` and `prepareForEngineReset` unchanged (forced flush, refresh without warming, publish check).
- Test hooks are JVM-wide `@volatile var`s on `TransportAspenPrimaryRelocationAction`'s companion, dispatched per index
  UUID through `RelocationHooks` (suites run in parallel in one JVM).
- No timing assertion in any permanent test.

## Review Focus

1. Pre-flush throws (engine failed or closing, Aspen error): the relocation aborts before anything is blocked; the
   source stays primary at the same term and takes writes. Test in Task 2.
2. The pre-flush's publish fails and waits to be retried: the pre-flush must not refuse; `prepareForHandoff` still
   refuses under the block if the retry has not succeeded. Holds by construction (`prepareForRelocation` makes no
   publish check; the existing refusal tests of `prepareForHandoff` stand); the reviewer checks no check crept in.
3. Writes continue during the pre-flush: every acknowledged write is on the target after the move. Covered by the
   existing "a reroute move relocates ... while a client indexes" test, which must still pass.
4. An index with `refresh_interval: -1`: the pre-flush's refresh must not change what a later search shows beyond what
   the move already did (existing test "keeps unflushed documents across a move" must still pass).
5. The source's engine is not an `AspenPrimaryEngine` (a closed index's `NoOpEngine`): the pre-flush fails the same
   way `handOff` does, aborting. No new test: same branch as `handOff`'s, exercised through it.

---

### Task 1: `AspenPrimaryEngine.prepareForRelocation`

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngine.scala` (next to `prepareForHandoff`, ~line 264)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenPrimaryEngineSuite.scala`

**Interfaces:**
- Produces: `def prepareForRelocation(): Unit` on `AspenPrimaryEngine`.

- [ ] **Step 1: Write the failing tests** in `AspenPrimaryEngineSuite`, using `onShard()` and `published(index)` as
  the existing refresh test does:

```scala
atest("a relocation's pre-flush commits and publishes everything indexed, leaving nothing uncommitted"):
  onShard(): (index, _, fixture) =>
    val engine = fixture.openEngine().asInstanceOf[AspenPrimaryEngine]
    try
      (0 until 5).foreach(i => fixture.index(engine, s"doc-$i"))
      engine.getTranslogStats.getUncommittedOperations shouldBe 5
      engine.prepareForRelocation()
      engine.getTranslogStats.getUncommittedOperations shouldBe 0
      published(index)._1 shouldBe 5
    finally engine.close()

atest("a relocation's pre-flush warms what it brings, as any refresh"):
  // as "a hand-off's flush and refresh do not wait for a warm", with RecordingWarm and withPrimaryWarming:
  // index doc-0, refresh, warm.awaitCalls(1); index doc-1; engine.prepareForRelocation(); warm.awaitCalls(2)
```

- [ ] **Step 2: Run them, expect a compile failure** (`prepareForRelocation` undefined)

Run: `sbt 'testOnly *AspenPrimaryEngineSuite -- -z "pre-flush"'`

- [ ] **Step 3: Implement `prepareForRelocation(): Unit`**: `flush(false, true)` then `refresh("prepare-for-relocation")`;
  no `handingOff`, no publish check. Scaladoc: run before `IndexShard.relocated` blocks operations so the hand-off's
  own flush has little left; a failed publish is not refused here (`prepareForHandoff` checks it under the block).

- [ ] **Step 4: Run the suite, expect PASS**

Run: `sbt 'testOnly *AspenPrimaryEngineSuite'`

- [ ] **Step 5: Commit** `feat: pre-flush for a primary relocation`

### Task 2: The relocation action pre-flushes, times its phases

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/TransportAspenPrimaryRelocationAction.scala`
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/RelocationHooks.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenMoveSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenRelocationFailureSuite.scala`

**Interfaces:**
- Consumes: `AspenPrimaryEngine.prepareForRelocation()` (Task 1).
- Produces, in `object TransportAspenPrimaryRelocationAction`:
  - `final case class HandoffTimings(preFlushNanos: Long, permitWaitNanos: Long, handoffFlushNanos: Long, swapNanos: Long, replyNanos: Long)`:
    each phase's duration, `-1` for a phase not reached. `permitWaitNanos`: from calling `relocated` to `handOff`'s
    entry; `handoffFlushNanos`: `prepareForHandoff`; `swapNanos`: mark to `confirmReleased`; `replyNanos`: sending
    `HandoffAction` to its reply. Method `def pauseNanos: Long` = permitWait + handoffFlush + swap + reply (writes are
    blocked from the moment `relocated` starts waiting for permits).
  - Hooks: `afterPreFlush: ShardId => Unit` (on the source after the pre-flush, before `relocated`; an exception
    aborts as `beforeRelocated`'s does), `beforePrepareForHandoff: ShardId => Unit` (in `handOff`, permits held,
    before `prepareForHandoff`), `skipPreFlush: ShardId => Boolean` (default `_ => false`; measurement only),
    `onTimings: (ShardId, HandoffTimings) => Unit` (once the relocation's outcome is known, success or failure).
  - `RelocationHooks.Point` gains `AfterPreFlush` and `BeforePrepareForHandoff`, dispatched like the others.

- [ ] **Step 1: Write the failing tests.**

  In `AspenMoveSuite`:

```scala
atest("the hand-off's flush under the block finds nothing indexed before the move left to commit"):
  withAspenCluster(2): cluster =>
    val hooks = RelocationHooks.Registrations()
    try
      create(cluster, "preflushed", aspenIndex(1, "index.refresh_interval" -> "-1"))
      val source = cluster.nodeOf("preflushed", 0)
      val target = cluster.running.find(_ != source).get
      // bulk without refresh: 500 documents, all uncommitted
      // (cluster.client(cluster.master).prepareBulk() with 500 IndexRequests, RefreshPolicy.NONE)
      shardOn(cluster, source, "preflushed").translogStats().getUncommittedOperations shouldBe 500
      val underBlock = new AtomicInteger(-1)
      hooks.on(Point.BeforePrepareForHandoff, cluster, "preflushed"):
        underBlock.set(shardOn(cluster, source, "preflushed").translogStats().getUncommittedOperations)
      move(cluster, "preflushed", 0, source, target)
      waitForSettled(cluster, "preflushed")
      underBlock.get shouldBe 0
      relocatedCopyingNothing(cluster, "preflushed", target)
      refreshedCount(cluster, "preflushed") shouldBe 500
    finally hooks.reset()
```

  In `AspenRelocationFailureSuite`, beside "aborted before the swap":

```scala
atest("a pre-flush that fails aborts the relocation: the source stays primary and keeps writing"):
  // as "aborted before the swap", the hook at Point.AfterPreFlush throwing IllegalStateException("test: pre-flush failed");
  // same assertions: still on source, 30 docs after indexDocs(20 until 30), same term, AspenPrimaryEngine, not marked
```

- [ ] **Step 2: Run them, expect compile failures** (`Point.BeforePrepareForHandoff`, `Point.AfterPreFlush` undefined)

Run: `sbt 'testOnly *AspenMoveSuite *AspenRelocationFailureSuite -- -z "pre-flush"'` and
`-z "finds nothing indexed"`

- [ ] **Step 3: Implement in `TransportAspenPrimaryRelocationAction`.**
  - In `start`, after `beforeRelocated(request.shardId)`: unless `skipPreFlush(request.shardId)`, run
    `prepareForRelocation()` through `shard.withEngine`, failing on another engine with the same message form as
    `handOff`'s; then `afterPreFlush(request.shardId)`. Time it.
  - A per-relocation mutable timings holder (private class, fields defaulting to `-1`) created in `start`, passed to
    `handOff`; `handOff` calls `beforePrepareForHandoff` then times `prepareForHandoff`, the swap and the reply.
  - When `outer` completes (response or failure): build `HandoffTimings`, `log.debug` one line
    `"{}: primary relocation to {} {}: pre-flush [{}], permits [{}], hand-off flush [{}], swap [{}], reply [{}]"` (outcome
    `done`/`failed`, durations as `TimeValue.timeValueNanos(...)`, `-1` shown as `-`), and call `onTimings`.
  - Update the class scaladoc's numbered list: a step 0, the pre-flush, before `relocated`.
  - `RelocationHooks`: the two new points, installed as the others.

- [ ] **Step 4: Run the relocation suites, expect PASS**

Run: `sbt 'testOnly *AspenMoveSuite *AspenRelocationFailureSuite *AspenEngineSwapSuite *AspenReplicaSuite'`

- [ ] **Step 5: Commit** `feat: flush before a relocation blocks writes`

### Task 3: Measure, then document

**Files:**
- Test: `src/test/scala/io/github/aspen_ddp/lucene/elasticsearch/AspenMoveSuite.scala`
- Modify: `docs/Design.md`, `docs/superpowers/specs/2026-12-20-flush-before-relocation-design.md` ("Results"),
  `Todo.txt`

**Interfaces:**
- Consumes: `skipPreFlush`, `onTimings`, `HandoffTimings` (Task 2).

- [ ] **Step 1: Write the measurement test**, cancelled unless `-Daspen.measure.relocation=true`
  (`assume(sys.props.get("aspen.measure.relocation").contains("true"))`):
  `"measure: the write pause of a move with and without the pre-flush"`. For each mode (pre-flush skipped, not
  skipped), 3 runs, each on a fresh index (`refresh_interval: -1`): bulk 20,000 documents without refresh, set
  `skipPreFlush` to match that index's UUID for the skipped mode (restore `_ => false` in `finally`), set `onTimings`
  likewise to capture that index's timings, move, `waitForSettled`. Print per mode the median `handoffFlushNanos` and
  `pauseNanos` in ms. Assert only that every move ended on its target and every document is there.

- [ ] **Step 2: Run it**

Run: `sbt -Daspen.measure.relocation=true 'testOnly *AspenMoveSuite -- -z "measure:"'`
Expected: PASS, with the medians printed. Check `sbt 'testOnly *AspenMoveSuite'` reports it as canceled.

- [ ] **Step 3: Document.**
  - Spec's "Results": the medians for both modes, documents and runs used, and that it is an in-memory Aspen system
    (absolute numbers smaller than a real one's; the ratio is the point).
  - `docs/Design.md`: "Primary relocation" (the source's steps: the pre-flush before `relocated`, the debug timing
    line), "The hand-off's source" under "Caches and warming" (the pre-flush warms; the hand-off's flush does not), the
    bound paragraph that starts "The bound starts once `relocated` holds every permit" if it mentions the flush, and the
    measured result in one sentence.
  - `Todo.txt`: remove item 1, renumber the rest (and the "with item 4" cross-reference in item 2).

- [ ] **Step 4: Run the whole suite**

Run: `sbt test`
Expected: all pass (the measurement canceled).

- [ ] **Step 5: Commit** `docs: pre-flush measured, design updated`
