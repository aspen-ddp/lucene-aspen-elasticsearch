package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenIndex, NoSuchIndex}
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import io.github.aspen_ddp.lucene.elasticsearch.RelocationHooks.{FailOnce, Gate, Point}
import org.elasticsearch.ExceptionsHelper
import org.elasticsearch.action.NoShardAvailableActionException
import org.elasticsearch.action.admin.cluster.reroute.{ClusterRerouteRequest, TransportClusterRerouteAction}
import org.elasticsearch.action.bulk.BulkRequest
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.cluster.metadata.{MetadataIndexStateService, ProjectId}
import org.elasticsearch.cluster.routing.allocation.command.CancelAllocationCommand
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.engine.Engine

import java.util.concurrent.{CompletableFuture, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Try}

/** Primary relocations that fail, and failover meeting relocation: aborted before the engine swap (the source keeps its
  * writer), after it (the source fails the shard, the primary returns at a higher term), the hand-off's reply failed
  * or never sent (it times out), the relocation cancelled between the target's reply and `relocated`'s last check (a
  * write queued meanwhile is retried), failed releases of `write.lock`, a target that never answers the hand-off,
  * `_update` and realtime gets in the window between the hand-off and the target's start (retried, never stale), the
  * index closed or deleted mid-relocation, and the source's or the target's node lost. Where the source fails the
  * shard, a client indexes throughout, a write in flight while the window is held, and every acknowledged document is
  * found once the primary is back. Each test drives `TransportAspenPrimaryRelocationAction`'s test hooks
  * (`RelocationHooks`), reset after it
  */
class AspenRelocationFailureSuite extends AspenElasticsearchSuite:
  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  /** Runs `body` on a cluster of `nodes` nodes with `settings`, and the test's hook registrations, reset after it */
  private def withHooks[T](nodes: Int, settings: Settings = Settings.EMPTY)
                          (body: (TestCluster, RelocationHooks.Registrations) => T) =
    withAspenCluster(nodes, settings = settings): cluster =>
      val hooks = RelocationHooks.Registrations()
      try body(cluster, hooks)
      finally hooks.reset()

  /** `index`'s Aspen index name (its shard 0's) */
  private def aspenName(cluster: TestCluster, index: String): String =
    AspenDirectoryFactory.indexName(cluster.indexUUID(index), 0)

  /** Asserts node `target` took `write.lock` of `index` at the hand-off's term `term`, the term the source released it
    * at, and never waited for it (each obtain under 2.5 s, loose for the test run's load yet clearly below the 4 s
    * `lockWait` a held lock would cost): the source had released it
    */
  private def targetTookLockAtOnce(cluster: TestCluster, index: String, target: Int, term: Long)
      : org.scalatest.Assertion =
    val locks = TestAspenSystems.writeLocksOf(cluster.systemId.get, aspenName(cluster, index))
    val taken = locks.filter(l => l.nodeName == cluster.nodeName(target) && l.token == term)
    withClue(s"$locks: "):
      taken should not be empty
      all(taken.map(_.waited)) should be < 2500.millis

  /** Asserts, once the old copies have closed, that exactly one `write.lock` of `index` is held: the primary's, on its
    * node, at a token above `term`
    */
  private def onlyPrimaryHoldsLock(cluster: TestCluster, index: String, term: Long): org.scalatest.Assertion =
    val name = aspenName(cluster, index)
    def held = TestAspenSystems.writeLocksOf(cluster.systemId.get, name).filter(_.held)
    eventually(30.seconds)(held.size == 1)
    withClue(s"${TestAspenSystems.writeLocksOf(cluster.systemId.get, name)}: "):
      held should have size 1
      held.head.nodeName shouldBe cluster.nodeName(cluster.nodeOf(index, 0))
      held.head.token should be > term

  private def refreshedCount(cluster: TestCluster, index: String): Long =
    cluster.client(cluster.master).admin().indices().prepareRefresh(index).get()
    count(cluster, index)

  /** Creates `index` with one shard and documents 0 until `docs`; its primary's node and another, neither the master
    * when `offMaster` (so that either may be crashed)
    */
  private def setUp(cluster: TestCluster, index: String, docs: Int, offMaster: Boolean = false): (Int, Int) =
    create(cluster, index, aspenIndex(1))
    waitForSettled(cluster, index)
    indexDocs(cluster, index, 0 until docs)
    if offMaster && cluster.nodeOf(index, 0) == cluster.master then
      move(cluster, index, 0, cluster.master, cluster.running.find(_ != cluster.master).get)
      waitForSettled(cluster, index)
    val source = cluster.nodeOf(index, 0)
    val target = cluster.running.find(n => n != source && (!offMaster || n != cluster.master)).get
    (source, target)

  /** Asserts no node waited for `write.lock` (each obtain took under a second, far below the 4 s `lockWait`) */
  private def noLockWaits(cluster: TestCluster): org.scalatest.Assertion =
    for n <- cluster.running do
      withClue(s"${cluster.nodeName(n)}: "):
        all(TestAspenSystems.writeLockWaits(cluster.systemId.get, cluster.nodeName(n))) should be < 1.second
    succeed

  /** Asserts the primary came back at a term above `before` (one above, or more when it returns a round later) with
    * every one of `docs` documents, and takes writes. With an `indexer` (running through the failure), it goes on
    * acknowledging writes once the primary is back, and every document it had acknowledged is found
    */
  private def returnedAtHigherTerm(cluster: TestCluster, index: String, before: Long, docs: Int,
                                   indexer: Option[Indexer] = None): org.scalatest.Assertion =
    waitForSettled(cluster, index, if indexer.isDefined then MoveWhileIndexingTimeout else TestCluster.Timeout)
    term(cluster, index) should be > before
    indexer match
      case None =>
        refreshedCount(cluster, index) shouldBe docs
        indexDocs(cluster, index, docs until docs + 5)
        count(cluster, index) shouldBe docs + 5
      case Some(i) =>
        i.await(3)
        i.stop()
        countIds(cluster, index, (0 until docs).map(_.toString)) shouldBe docs
        withClue(s"of ${i.acked.size} acknowledged (${i.failures.size} failed): "):
          countIds(cluster, index, i.acked.asScala) shouldBe i.acked.size
        indexDocs(cluster, index, docs until docs + 5)
        countIds(cluster, index, (docs until docs + 5).map(_.toString)) shouldBe 5

  /** Runs `body` with an `Indexer` of `index` through the master's client that goes on through write failures, once
    * it has had 5 documents acknowledged
    */
  private def whileIndexing[T](cluster: TestCluster, index: String)(body: Indexer => T): T =
    indexing(cluster, index, cluster.master, stopOnFailure = false): indexer =>
      indexer.await(5)
      body(indexer)

  /** Keeps `gate`, once reached, held until a write of `indexer` is in flight in the window it holds, then releases it
    */
  private def writeDuring(gate: Gate, indexer: Indexer): Unit =
    gate.awaitReached(MoveWhileIndexingTimeout)
    try indexer.awaitInFlight()
    finally gate.release()

  atest("aborted before the swap: the source stays primary and keeps writing"):
    withHooks(2): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "aborted", 20)
      val before = term(cluster, "aborted")
      val refusals = new AtomicInteger()
      hooks.on(Point.BeforeRelocated, cluster, "aborted"):
        refusals.incrementAndGet()
        throw new IllegalStateException("test: relocation refused")
      move(cluster, "aborted", 0, source, target)
      eventually(30.seconds)(refusals.get >= 1) shouldBe true
      waitForSettled(cluster, "aborted")
      cluster.nodeOf("aborted", 0) shouldBe source
      indexDocs(cluster, "aborted", 20 until 30)
      count(cluster, "aborted") shouldBe 30
      term(cluster, "aborted") shouldBe before
      shardOn(cluster, source, "aborted").withEngine[Engine](e => e) shouldBe a[AspenPrimaryEngine]
      AspenHandoffs.isMarked(shardOn(cluster, source, "aborted").store()) shouldBe false

  atest("a pre-flush that fails aborts the relocation: the source stays primary and keeps writing"):
    withHooks(2): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "preflush", 20)
      val before = term(cluster, "preflush")
      val refusals = new AtomicInteger()
      hooks.on(Point.AfterPreFlush, cluster, "preflush"):
        refusals.incrementAndGet()
        throw new IllegalStateException("test: pre-flush failed")
      move(cluster, "preflush", 0, source, target)
      eventually(30.seconds)(refusals.get >= 1) shouldBe true
      waitForSettled(cluster, "preflush")
      cluster.nodeOf("preflush", 0) shouldBe source
      indexDocs(cluster, "preflush", 20 until 30)
      count(cluster, "preflush") shouldBe 30
      term(cluster, "preflush") shouldBe before
      shardOn(cluster, source, "preflush").withEngine[Engine](e => e) shouldBe a[AspenPrimaryEngine]
      AspenHandoffs.isMarked(shardOn(cluster, source, "preflush").store()) shouldBe false

  atest("a relocation cancelled during the pre-flush gives up before blocking writes; the next one goes ahead"):
    withHooks(2): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "cancelled-early", 20)
      val before = term(cluster, "cancelled-early")
      val timings = new java.util.concurrent.CompletableFuture[TransportAspenPrimaryRelocationAction.HandoffTimings]()
      hooks.onTimings(cluster, "cancelled-early")(t => timings.complete(t): Unit)
      // Cancelled once the pre-flush is done, and applied on the source before it goes on. The cancel is followed at
      // once by a new relocation to the same node (the move made it the shard's desired node) under a new target
      // allocation. The reroute is not awaited: its acknowledgement needs the target to apply the cancel, and the
      // target waits on this source
      val cancelled = new java.util.concurrent.atomic.AtomicBoolean()
      hooks.on(Point.AfterPreFlush, cluster, "cancelled-early"):
        if cancelled.compareAndSet(false, true) then cancelOnce()
      def cancelOnce(): Unit =
        def targetAllocation = Option(shardOn(cluster, source, "cancelled-early").routingEntry())
          .filter(_.relocating).map(_.getTargetRelocatingShard.allocationId.getId)
        val first = targetAllocation
        val timeout = TestCluster.timeValue(TestCluster.Timeout)
        val cancel = new ClusterRerouteRequest(timeout, timeout).add(new CancelAllocationCommand("cancelled-early", 0,
          cluster.nodeName(target), false, ProjectId.DEFAULT))
        cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE, cancel)
        eventually(30.seconds)(targetAllocation != first) shouldBe true: Unit
      move(cluster, "cancelled-early", 0, source, target)
      val t = timings.get(TestCluster.Timeout.toMillis, TimeUnit.MILLISECONDS)
      withClue(s"$t: "):
        t.preFlush should be >= 0L
        // `relocated`, which takes every operation permit before it checks the routing, was never called
        t.permitWait shouldBe -1L
      // The new relocation goes ahead
      waitForSettled(cluster, "cancelled-early")
      cluster.nodeOf("cancelled-early", 0) shouldBe target
      indexDocs(cluster, "cancelled-early", 20 until 30)
      count(cluster, "cancelled-early") shouldBe 30
      term(cluster, "cancelled-early") shouldBe before

  atest("aborted after the swap: the source fails the shard, the primary returns at a higher term with every document"):
    withHooks(2): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "swapped", 20)
      val before = term(cluster, "swapped")
      val gate = Gate()
      val refusal = FailOnce("the target refuses to open")
      hooks.on(Point.BeforeTargetOpen, cluster, "swapped"):
        gate.hold()
        refusal()
      whileIndexing(cluster, "swapped"): indexer =>
        move(cluster, "swapped", 0, source, target)
        // Held after the swap, before the target opens: the source holds every permit, its engine a search engine
        writeDuring(gate, indexer)
        eventually(30.seconds)(refusal.calls.get >= 1) shouldBe true
        returnedAtHigherTerm(cluster, "swapped", before, 20, Some(indexer))

  atest("a hand-off reply that fails after the target opened"):
    withHooks(2): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "unanswered", 20)
      val before = term(cluster, "unanswered")
      val handoffs = new AtomicInteger()
      hooks.on(Point.BeforeHandoff, cluster, "unanswered")(handoffs.incrementAndGet(): Unit)
      val gate = Gate()
      val lost = FailOnce("the target's reply is lost")
      hooks.on(Point.AfterTargetActivated, cluster, "unanswered"):
        gate.hold()
        lost()
      whileIndexing(cluster, "unanswered"): indexer =>
        move(cluster, "unanswered", 0, source, target)
        // Held with the target open as primary, at the source's term; the source still holds every permit
        writeDuring(gate, indexer)
        eventually(30.seconds)(lost.calls.get >= 1) shouldBe true
        returnedAtHigherTerm(cluster, "unanswered", before, 20, Some(indexer))
      handoffs.get should be >= 1
      targetTookLockAtOnce(cluster, "unanswered", target, before)
      onlyPrimaryHoldsLock(cluster, "unanswered", before)

  atest("a hand-off reply that never arrives: the source fails the shard once the hand-off times out"):
    val settings = Settings.builder().put("indices.recovery.internal_action_timeout", "3s").build()
    withHooks(2, settings): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "dropped", 20)
      val before = term(cluster, "dropped")
      val failures = watchFailedAllocations(cluster, "dropped")
      val gate = Gate()
      // The target opens the primary and activates it, then its reply never leaves
      hooks.on(Point.AfterTargetActivated, cluster, "dropped")(gate.hold())
      whileIndexing(cluster, "dropped"): indexer =>
        move(cluster, "dropped", 0, source, target)
        gate.awaitReached()
        try
          indexer.awaitInFlight()
          withClue("the primary never returned while the target's reply was held: "):
            eventually(30.seconds)(term(cluster, "dropped") > before) shouldBe true
        finally gate.release()
        returnedAtHigherTerm(cluster, "dropped", before, 20, Some(indexer))
      withClue(s"$failures: "):
        failures.asScala.exists(_.contains("the primary hand-off failed after the engine swap")) shouldBe true
      targetTookLockAtOnce(cluster, "dropped", target, before)
      onlyPrimaryHoldsLock(cluster, "dropped", before)

  atest("a write queued during a hand-off cancelled at the last moment is retried, not failed"):
    withHooks(3): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "cancelled", 20)
      val before = term(cluster, "cancelled")
      val gate = Gate()
      hooks.on(Point.AfterHandoffReply, cluster, "cancelled")(gate.hold())
      move(cluster, "cancelled", 0, source, target)
      // The target has opened the primary and replied; the source still holds every permit
      gate.awaitReached()
      val queued =
        try
          val queued = CompletableFuture.supplyAsync(() =>
            cluster.client(source).bulk(new BulkRequest()
              .add(new IndexRequest("cancelled").id("queued").source(Map[String, Any]("n" -> -1).asJava))).get())
          Thread.sleep(500)
          queued.isDone shouldBe false
          // Kept off the target first, or the balancer would start the move again as the cancel fails the target,
          // leaving the source relocating
          cluster.client(cluster.master).admin().indices().prepareUpdateSettings("cancelled").setSettings(
            Settings.builder().put("index.routing.allocation.exclude._name", cluster.nodeName(target))).get(timeout)
          cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE,
            new ClusterRerouteRequest(timeout, timeout).add(new CancelAllocationCommand("cancelled", 0,
              cluster.nodeName(target), false, ProjectId.DEFAULT))).get()
          eventually(30.seconds)(!shardOn(cluster, source, "cancelled").routingEntry().relocating) shouldBe true
          // Released, `relocated`'s last check finds the relocation cancelled
          queued
        finally gate.release()
      val response = queued.get(60, TimeUnit.SECONDS)
      withClue(s"${response.buildFailureMessage()}: "):
        response.hasFailures shouldBe false
      returnedAtHigherTerm(cluster, "cancelled", before, 21)
      cluster.client(cluster.master).prepareGet("cancelled", "queued").get(timeout).isExists shouldBe true

  atest("a failed release fails the shard before any hand-off is sent"):
    withHooks(2): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "unreleased", 20)
      val before = term(cluster, "unreleased")
      val received = new AtomicInteger()
      hooks.on(Point.OnHandoffReceived, cluster, "unreleased")(received.incrementAndGet(): Unit)
      val failures = watchFailedAllocations(cluster, "unreleased")
      // The writer's release as its engine closes fails (InternalEngine logs it), and so does the release of
      // `confirmReleased`, which takes its own unreleased fence again first
      TestAspenSystems.failWriteLockReleases(cluster.systemId.get, cluster.nodeName(source), 2)
      // Held at `confirmReleased`'s obtain: swapped, the writer's release failed
      val window = TestAspenSystems.gateWriteLock(cluster.systemId.get, cluster.nodeName(source), afterObtain = false)
      whileIndexing(cluster, "unreleased"): indexer =>
        move(cluster, "unreleased", 0, source, target)
        window.awaitReached(30.seconds)
        try indexer.awaitInFlight()
        finally window.open()
        eventually(30.seconds)(!failures.isEmpty) shouldBe true
        // Read as the master sees the source failed: the balancer may move the returned primary again later
        received.get shouldBe 0
        returnedAtHigherTerm(cluster, "unreleased", before, 20, Some(indexer))
      // Nothing but the source ever held write.lock at the hand-off's term
      val atTerm = TestAspenSystems.writeLocksOf(cluster.systemId.get, aspenName(cluster, "unreleased"))
        .filter(_.token == before)
      atTerm.map(_.nodeName).distinct shouldBe Seq(cluster.nodeName(source))
      onlyPrimaryHoldsLock(cluster, "unreleased", before)

  atest("a failed release of the writer's lock is made good by confirmReleased: the move goes on"):
    withHooks(2): (cluster, _) =>
      val (source, target) = setUp(cluster, "remade", 20)
      val before = term(cluster, "remade")
      TestAspenSystems.failWriteLockReleases(cluster.systemId.get, cluster.nodeName(source), 1)
      move(cluster, "remade", 0, source, target)
      waitForSettled(cluster, "remade")
      cluster.nodeOf("remade", 0) shouldBe target
      term(cluster, "remade") shouldBe before
      targetTookLockAtOnce(cluster, "remade", target, before)
      refreshedCount(cluster, "remade") shouldBe 20

  /** Closes `index` while a relocation of its primary is held at `gate`, which `hold` installs, then reopens it.
    * Once closed, no `write.lock` of the shard is left held but the closed shard's own: every lock obtained before the
    * close (the source's writer) is released, and of those obtained since (a target's writer, if the hand-off went on,
    * and the closed shard's `NoOpEngine`) only one is held, on the closed shard's node. Lock waits alone could not show
    * it: closing and reopening raise the term, which fences an old holder at once
    */
  private def closeDuring(cluster: TestCluster, index: String, docs: Int, hooks: RelocationHooks.Registrations,
                          hold: Gate => Unit): Unit =
    val source = cluster.nodeOf(index, 0)
    val target = cluster.running.find(_ != source).get
    val name = AspenDirectoryFactory.indexName(cluster.indexUUID(index), 0)
    val gate = Gate()
    hold(gate)
    move(cluster, index, 0, source, target)
    gate.awaitReached()
    val mark = TestAspenSystems.nextLockSeq
    val closed = cluster.client(cluster.master).admin().indices().prepareClose(index).execute()
    // The close has reached the source while the relocation is held: its applied state blocks the index for it
    try
      withClue("the close never reached the source: "):
        eventually(30.seconds)(cluster.state(source).blocks.hasIndexBlockWithId(ProjectId.DEFAULT, index,
          MetadataIndexStateService.INDEX_CLOSED_BLOCK_ID)) shouldBe true
    finally gate.release()
    closed.get(60, TimeUnit.SECONDS).isAcknowledged shouldBe true
    waitForSettled(cluster, index)
    val locks = TestAspenSystems.writeLocksOf(cluster.systemId.get, name)
    withClue(s"$locks: "):
      locks.filter(_.seq < mark) should not be empty
      locks.filter(l => l.seq < mark && l.held) shouldBe empty
      val held = locks.filter(_.held)
      held should have size 1
      held.head.nodeName shouldBe cluster.nodeName(cluster.nodeOf(index, 0))
    hooks.reset()
    cluster.client(cluster.master).admin().indices().prepareOpen(index).get(timeout).isAcknowledged shouldBe true
    waitForSettled(cluster, index)
    refreshedCount(cluster, index) shouldBe docs
    noLockWaits(cluster)

  atest("closing the index mid-relocation, before and after the swap, then reopening it"):
    withHooks(2): (cluster, hooks) =>
      setUp(cluster, "closing", 20)
      closeDuring(cluster, "closing", 20, hooks,
        gate => hooks.on(Point.BeforeRelocated, cluster, "closing")(gate.hold()))
      indexDocs(cluster, "closing", 20 until 30)
      closeDuring(cluster, "closing", 30, hooks, gate => hooks.on(Point.BeforeHandoff, cluster, "closing")(gate.hold()))
      indexDocs(cluster, "closing", 30 until 40)
      count(cluster, "closing") shouldBe 40

  atest("a target that never answers the hand-off: the source fails the shard once the hand-off times out"):
    val settings = Settings.builder().put("indices.recovery.internal_action_timeout", "3s").build()
    withHooks(2, settings): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "hung", 20)
      val before = term(cluster, "hung")
      val gate = Gate()
      hooks.on(Point.OnHandoffReceived, cluster, "hung")(gate.hold())
      move(cluster, "hung", 0, source, target)
      gate.awaitReached()
      // The target is connected but never answers: the source must give up and fail the shard on its own
      try
        withClue("the primary never returned while the target held the hand-off: "):
          eventually(30.seconds)(term(cluster, "hung") > before) shouldBe true
      finally gate.release()
      returnedAtHigherTerm(cluster, "hung", before, 20)

  atest("between the hand-off and the target's start, _update and realtime gets are retried, never stale"):
    withHooks(3): (cluster, hooks) =>
      create(cluster, "window", aspenIndex(1, "index.number_of_replicas" -> "1"))
      waitForSettled(cluster, "window")
      indexDocs(cluster, "window", 0 until 5)
      val source = cluster.nodeOf("window", 0)
      val replica = shardsOf(cluster, "window").find(!_.primary).map(s =>
        cluster.running.find(cluster.nodeId(_) == s.currentNodeId).get).get
      val target = cluster.running.find(n => n != source && n != replica).get
      val gate = Gate()
      hooks.on(Point.AfterStartReply, cluster, "window")(gate.hold())
      move(cluster, "window", 0, source, target)
      gate.awaitReached()
      val client = cluster.client(cluster.master)
      // The window: the source has handed off, and the cluster state still routes to it as the started primary
      val withSearchEngine = shardOn(cluster, source, "window").withEngine[Engine](e => e)
      withSearchEngine shouldBe a[AspenSearchEngine]
      val routed = shardsOf(cluster, "window").find(_.primary).get
      routed.currentNodeId shouldBe cluster.nodeId(source)
      routed.relocating shouldBe true
      // The source is out of primary mode, so writes wait for the target's start (stock behaviour), while an
      // `_update` (which reads on the source without a permit) and realtime gets reach the source's engine
      val written = CompletableFuture.supplyAsync(() =>
        client.prepareIndex("window").setId("w").setSource("n", -1).get(timeout))
      val updated = CompletableFuture.supplyAsync(() =>
        client.prepareUpdate("window", "0").setDoc("n", 100).get(timeout))
      def realtimeGet(preference: String) = CompletableFuture.supplyAsync(() =>
        client.prepareGet("window", "0").setRealtime(true).setPreference(preference).get(timeout))
      val onSource = realtimeGet(s"_prefer_nodes:${cluster.nodeId(source)}")
      val viaReplica = realtimeGet(s"_only_nodes:${cluster.nodeId(replica)}")
      Thread.sleep(1000)
      // Each waits to be retried once the target starts, rather than failing or answering from the source
      def state[T](f: CompletableFuture[T]) =
        if f.isDone then Try(f.join()).toString else "pending"
      withClue(s"write ${state(written)}, update ${state(updated)}, get on the source ${state(onSource)}, " +
        s"get via the replica ${state(viaReplica)}: "):
        Seq(written, updated, onSource, viaReplica).map(_.isDone) shouldBe Seq(false, false, false, false)
      gate.release()
      written.get(60, TimeUnit.SECONDS).getResult.name() shouldBe "CREATED"
      updated.get(60, TimeUnit.SECONDS).getResult.name() shouldBe "UPDATED"
      def n(response: org.elasticsearch.action.get.GetResponse): Any =
        withClue(s"$response: "):
          response.isExists shouldBe true
        response.getSourceAsMap.get("n")
      // Concurrent with the update: either value, from wherever the get was retried
      Seq[Any](0, 100) should contain(n(onSource.get(60, TimeUnit.SECONDS)))
      Seq[Any](0, 100) should contain(n(viaReplica.get(60, TimeUnit.SECONDS)))
      waitForSettled(cluster, "window")
      cluster.nodeOf("window", 0) shouldBe target
      n(client.prepareGet("window", "0").setRealtime(true).get(timeout)) shouldBe (100: Any)
      n(client.prepareGet("window", "0").setRealtime(true)
        .setPreference(s"_only_nodes:${cluster.nodeId(replica)}").get(timeout)) shouldBe (100: Any)
      n(client.prepareGet("window", "w").setRealtime(true).get(timeout)) shouldBe (-1: Any)

  atest("between the hand-off and the target's start, a realtime get pinned to the source fails NoShardAvailable"):
    withHooks(2): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "pinned", 5)
      val gate = Gate()
      hooks.on(Point.AfterStartReply, cluster, "pinned")(gate.hold())
      move(cluster, "pinned", 0, source, target)
      gate.awaitReached()
      val outcome =
        try
          // The window: the source has handed off, and the cluster state still routes to it as the started primary
          shardsOf(cluster, "pinned").find(_.primary).get.currentNodeId shouldBe cluster.nodeId(source)
          Try(cluster.client(cluster.master).prepareGet("pinned", "0").setRealtime(true)
            .setPreference(s"_only_nodes:${cluster.nodeId(source)}").get(timeout))
        finally gate.release()
      withClue(s"$outcome: "):
        outcome.failed.toOption.map(ExceptionsHelper.unwrapCause) match
          case Some(e) => e shouldBe a[NoShardAvailableActionException]
          case None => fail("the get answered")
      waitForSettled(cluster, "pinned")
      cluster.client(cluster.master).prepareGet("pinned", "0").setRealtime(true)
        .setPreference(s"_only_nodes:${cluster.nodeId(target)}").get(timeout).isExists shouldBe true

  private def aspenIndexExists(name: String): Boolean =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)) match
      case Failure(_: NoSuchIndex) => false
      case Failure(e) => throw e
      case _ => true

  atest("deleting the index mid-relocation leaves no Aspen index"):
    withHooks(2): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "deleted", 20)
      val name = AspenDirectoryFactory.indexName(cluster.indexUUID("deleted"), 0)
      aspenIndexExists(name) shouldBe true
      val gate = Gate()
      hooks.on(Point.BeforeHandoff, cluster, "deleted")(gate.hold())
      move(cluster, "deleted", 0, source, target)
      gate.awaitReached()
      val deleted = cluster.client(cluster.master).admin().indices().prepareDelete("deleted").execute()
      // The deletion has reached the source while the hand-off is held: its applied state no longer has the index
      try
        withClue("the deletion never reached the source: "):
          eventually(30.seconds)(!cluster.state(source).metadata.getProject(ProjectId.DEFAULT).hasIndex("deleted"))
            .shouldBe(true)
      finally gate.release()
      deleted.get(60, TimeUnit.SECONDS).isAcknowledged shouldBe true
      eventually(30.seconds)(!aspenIndexExists(name) &&
        AspenDeletions.get(cluster.state().metadata.getProject(ProjectId.DEFAULT)).pending.isEmpty) shouldBe true

  atest("the target's node lost right after the move: failover from the target"):
    withHooks(3): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "target-lost", 20, offMaster = true)
      val before = term(cluster, "target-lost")
      move(cluster, "target-lost", 0, source, target)
      waitForSettled(cluster, "target-lost")
      cluster.nodeOf("target-lost", 0) shouldBe target
      indexDocs(cluster, "target-lost", 20 until 30)
      cluster.crashNode(target)
      waitForSettled(cluster, "target-lost")
      term(cluster, "target-lost") should be > before
      refreshedCount(cluster, "target-lost") shouldBe 30
      indexDocs(cluster, "target-lost", 30 until 35)
      count(cluster, "target-lost") shouldBe 35

  atest("the source's node lost mid-relocation"):
    withHooks(3): (cluster, hooks) =>
      val (source, target) = setUp(cluster, "source-lost", 20, offMaster = true)
      val before = term(cluster, "source-lost")
      // Held after the swap: the source has released write.lock, the target has not taken it
      val gate = Gate()
      hooks.on(Point.BeforeHandoff, cluster, "source-lost")(gate.hold())
      move(cluster, "source-lost", 0, source, target)
      gate.awaitReached()
      try cluster.crashNode(source)
      finally gate.release()
      waitForSettled(cluster, "source-lost")
      term(cluster, "source-lost") should be > before
      refreshedCount(cluster, "source-lost") shouldBe 20
      indexDocs(cluster, "source-lost", 20 until 25)
      count(cluster, "source-lost") shouldBe 25
