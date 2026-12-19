package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenIndex, NoSuchIndex}
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import io.github.aspen_ddp.lucene.elasticsearch.TransportAspenPrimaryRelocationAction as Relocation
import org.elasticsearch.action.admin.cluster.reroute.{ClusterRerouteRequest, TransportClusterRerouteAction}
import org.elasticsearch.action.bulk.BulkRequest
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.cluster.routing.allocation.command.CancelAllocationCommand
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.engine.Engine
import org.elasticsearch.index.shard.ShardId

import java.util.concurrent.{CompletableFuture, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Try}

/** Primary relocations that fail, and failover meeting relocation: aborted before the engine swap (the source keeps its
  * writer), after it (the source fails the shard, the primary returns at a higher term), the hand-off's reply lost, the
  * relocation cancelled between the target's reply and `relocated`'s last check (a write queued meanwhile is retried),
  * a failed release, a target that never answers the hand-off (it times out), `_update` and realtime gets in the
  * window between the hand-off and the target's start (retried, never stale), the index closed or deleted
  * mid-relocation, and the source's or the target's node lost. Each test drives
  * `TransportAspenPrimaryRelocationAction`'s test hooks, reset after it
  */
class AspenRelocationFailureSuite extends AspenElasticsearchSuite:
  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  /** Holds the first thread that calls `hold` until `release` (at most a minute: a failing test never leaves a node's
    * thread blocked for good; an interrupted or expired hold throws, failing the step it holds)
    */
  private final class Gate:
    private val first = new AtomicBoolean()
    private val reached = new CountDownLatch(1)
    private val released = new CountDownLatch(1)

    def hold(): Unit =
      if first.compareAndSet(false, true) then
        reached.countDown()
        if !released.await(60, TimeUnit.SECONDS) then
          throw new IllegalStateException("test: the gate was never released")

    def release(): Unit = released.countDown()

    def awaitReached(): Unit =
      withClue("the gate was never reached: "):
        reached.await(30, TimeUnit.SECONDS) shouldBe true

  /** A hook that throws once, then does nothing; `calls` counts its calls */
  private final class FailOnce(what: String):
    val calls = new AtomicInteger()
    def apply(): Unit =
      if calls.incrementAndGet() == 1 then
        throw new IllegalStateException(s"test: $what")

  private def resetHooks(): Unit =
    Relocation.beforeRelocated = _ => ()
    Relocation.beforeHandoff = _ => ()
    Relocation.afterHandoffReply = _ => ()
    Relocation.onHandoffReceived = _ => ()
    Relocation.beforeTargetOpen = _ => ()
    Relocation.afterTargetActivated = _ => ()
    Relocation.afterStartReply = _ => ()

  /** A hook running `action` for `index`'s shards only: hooks are JVM-wide, and other suites relocate primaries in
    * this JVM meanwhile
    */
  private def only(cluster: TestCluster, index: String)(action: => Unit): ShardId => Unit =
    val uuid = cluster.indexUUID(index)
    shardId =>
      if shardId.getIndex.getUUID == uuid then
        action

  /** Runs `body` on a cluster of `nodes` nodes with `settings`, the hooks reset after it */
  private def withHooks[T](nodes: Int, settings: Settings = Settings.EMPTY)(body: TestCluster => T) =
    withAspenCluster(nodes, settings = settings): cluster =>
      try body(cluster)
      finally resetHooks()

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
    * every one of `docs` documents, and takes writes
    */
  private def returnedAtHigherTerm(cluster: TestCluster, index: String, before: Long, docs: Int)
      : org.scalatest.Assertion =
    waitForSettled(cluster, index)
    term(cluster, index) should be > before
    refreshedCount(cluster, index) shouldBe docs
    indexDocs(cluster, index, docs until docs + 5)
    count(cluster, index) shouldBe docs + 5

  atest("aborted before the swap: the source stays primary and keeps writing"):
    withHooks(2): cluster =>
      val (source, target) = setUp(cluster, "aborted", 20)
      val before = term(cluster, "aborted")
      val refusals = new AtomicInteger()
      Relocation.beforeRelocated = only(cluster, "aborted"):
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

  atest("aborted after the swap: the source fails the shard, the primary returns at a higher term with every document"):
    withHooks(2): cluster =>
      val (source, target) = setUp(cluster, "swapped", 20)
      val before = term(cluster, "swapped")
      val refusal = FailOnce("the target refuses to open")
      Relocation.beforeTargetOpen = only(cluster, "swapped")(refusal())
      move(cluster, "swapped", 0, source, target)
      eventually(30.seconds)(refusal.calls.get >= 1) shouldBe true
      returnedAtHigherTerm(cluster, "swapped", before, 20)

  atest("a hand-off reply that fails after the target opened"):
    withHooks(2): cluster =>
      val (source, target) = setUp(cluster, "unanswered", 20)
      val before = term(cluster, "unanswered")
      val handoffs = new AtomicInteger()
      Relocation.beforeHandoff = only(cluster, "unanswered")(handoffs.incrementAndGet(): Unit)
      val lost = FailOnce("the target's reply is lost")
      Relocation.afterTargetActivated = only(cluster, "unanswered")(lost())
      move(cluster, "unanswered", 0, source, target)
      eventually(30.seconds)(lost.calls.get >= 1) shouldBe true
      returnedAtHigherTerm(cluster, "unanswered", before, 20)
      handoffs.get should be >= 1
      noLockWaits(cluster)

  atest("a write queued during a hand-off cancelled at the last moment is retried, not failed"):
    withHooks(3): cluster =>
      val (source, target) = setUp(cluster, "cancelled", 20)
      val before = term(cluster, "cancelled")
      val gate = Gate()
      Relocation.afterHandoffReply = only(cluster, "cancelled")(gate.hold())
      move(cluster, "cancelled", 0, source, target)
      // The target has opened the primary and replied; the source still holds every permit
      gate.awaitReached()
      val queued = CompletableFuture.supplyAsync(() =>
        cluster.client(source).bulk(new BulkRequest()
          .add(new IndexRequest("cancelled").id("queued").source(Map[String, Any]("n" -> -1).asJava))).get())
      Thread.sleep(500)
      queued.isDone shouldBe false
      // Kept off the target first, or the balancer would start the move again as the cancel fails the target,
      // leaving the source relocating
      cluster.client(cluster.master).admin().indices().prepareUpdateSettings("cancelled").setSettings(
        Settings.builder().put("index.routing.allocation.exclude._name", cluster.nodeName(target))).get(timeout)
      cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE, new ClusterRerouteRequest(timeout,
        timeout).add(new CancelAllocationCommand("cancelled", 0, cluster.nodeName(target), false,
          ProjectId.DEFAULT))).get()
      eventually(30.seconds)(!shardOn(cluster, source, "cancelled").routingEntry().relocating) shouldBe true
      // `relocated`'s last check now finds the relocation cancelled
      gate.release()
      val response = queued.get(60, TimeUnit.SECONDS)
      withClue(s"${response.buildFailureMessage()}: "):
        response.hasFailures shouldBe false
      returnedAtHigherTerm(cluster, "cancelled", before, 21)
      cluster.client(cluster.master).prepareGet("cancelled", "queued").get(timeout).isExists shouldBe true

  atest("a failed release fails the shard before any hand-off is sent"):
    withHooks(2): cluster =>
      val (source, target) = setUp(cluster, "unreleased", 20)
      val before = term(cluster, "unreleased")
      val received = new AtomicInteger()
      Relocation.onHandoffReceived = only(cluster, "unreleased")(received.incrementAndGet(): Unit)
      val failures = watchFailedAllocations(cluster, "unreleased")
      TestAspenSystems.failNextWriteLockRelease(cluster.systemId.get, cluster.nodeName(source))
      move(cluster, "unreleased", 0, source, target)
      eventually(30.seconds)(!failures.isEmpty) shouldBe true
      // Read as the master sees the source failed: the balancer may move the returned primary again later
      received.get shouldBe 0
      returnedAtHigherTerm(cluster, "unreleased", before, 20)
      noLockWaits(cluster)

  /** Closes `index` while a relocation of its primary is held at `gate`, which `hold` installs, then reopens it.
    * Once closed, no `write.lock` of the shard is left held but the closed shard's own: every lock obtained before the
    * close (the source's writer) is released, and of those obtained since (a target's writer, if the hand-off went on,
    * and the closed shard's `NoOpEngine`) only one is held, on the closed shard's node. Lock waits alone could not show
    * it: closing and reopening raise the term, which fences an old holder at once
    */
  private def closeDuring(cluster: TestCluster, index: String, docs: Int, hold: Gate => Unit): Unit =
    val source = cluster.nodeOf(index, 0)
    val target = cluster.running.find(_ != source).get
    val name = AspenDirectoryFactory.indexName(cluster.indexUUID(index), 0)
    val gate = Gate()
    hold(gate)
    move(cluster, index, 0, source, target)
    gate.awaitReached()
    val mark = TestAspenSystems.nextLockSeq
    val closed = cluster.client(cluster.master).admin().indices().prepareClose(index).execute()
    Thread.sleep(1000)
    gate.release()
    closed.get(60, TimeUnit.SECONDS).isAcknowledged shouldBe true
    waitForSettled(cluster, index)
    val locks = TestAspenSystems.writeLocksOf(cluster.systemId.get, name)
    withClue(s"$locks: "):
      locks.filter(_.seq < mark) should not be empty
      locks.filter(l => l.seq < mark && l.held) shouldBe empty
      val held = locks.filter(_.held)
      held should have size 1
      held.head.nodeName shouldBe cluster.nodeName(cluster.nodeOf(index, 0))
    resetHooks()
    cluster.client(cluster.master).admin().indices().prepareOpen(index).get(timeout).isAcknowledged shouldBe true
    waitForSettled(cluster, index)
    refreshedCount(cluster, index) shouldBe docs
    noLockWaits(cluster)

  atest("closing the index mid-relocation, before and after the swap, then reopening it"):
    withHooks(2): cluster =>
      setUp(cluster, "closing", 20)
      closeDuring(cluster, "closing", 20, gate => Relocation.beforeRelocated = only(cluster, "closing")(gate.hold()))
      indexDocs(cluster, "closing", 20 until 30)
      closeDuring(cluster, "closing", 30, gate => Relocation.beforeHandoff = only(cluster, "closing")(gate.hold()))
      indexDocs(cluster, "closing", 30 until 40)
      count(cluster, "closing") shouldBe 40

  atest("a target that never answers the hand-off: the source fails the shard once the hand-off times out"):
    val settings = Settings.builder().put("indices.recovery.internal_action_timeout", "3s").build()
    withHooks(2, settings): cluster =>
      val (source, target) = setUp(cluster, "hung", 20)
      val before = term(cluster, "hung")
      val gate = Gate()
      Relocation.onHandoffReceived = only(cluster, "hung")(gate.hold())
      move(cluster, "hung", 0, source, target)
      gate.awaitReached()
      // The target is connected but never answers: the source must give up and fail the shard on its own
      try
        withClue("the primary never returned while the target held the hand-off: "):
          eventually(30.seconds)(term(cluster, "hung") > before) shouldBe true
      finally gate.release()
      returnedAtHigherTerm(cluster, "hung", before, 20)

  atest("between the hand-off and the target's start, _update and realtime gets are retried, never stale"):
    withHooks(3): cluster =>
      create(cluster, "window", aspenIndex(1, "index.number_of_replicas" -> "1"))
      waitForSettled(cluster, "window")
      indexDocs(cluster, "window", 0 until 5)
      val source = cluster.nodeOf("window", 0)
      val replica = shardsOf(cluster, "window").find(!_.primary).map(s =>
        cluster.running.find(cluster.nodeId(_) == s.currentNodeId).get).get
      val target = cluster.running.find(n => n != source && n != replica).get
      val gate = Gate()
      Relocation.afterStartReply = only(cluster, "window")(gate.hold())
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

  private def aspenIndexExists(name: String): Boolean =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)) match
      case Failure(_: NoSuchIndex) => false
      case Failure(e) => throw e
      case _ => true

  atest("deleting the index mid-relocation leaves no Aspen index"):
    withHooks(2): cluster =>
      val (source, target) = setUp(cluster, "deleted", 20)
      val name = AspenDirectoryFactory.indexName(cluster.indexUUID("deleted"), 0)
      aspenIndexExists(name) shouldBe true
      val gate = Gate()
      Relocation.beforeHandoff = only(cluster, "deleted")(gate.hold())
      move(cluster, "deleted", 0, source, target)
      gate.awaitReached()
      val deleted = cluster.client(cluster.master).admin().indices().prepareDelete("deleted").execute()
      Thread.sleep(1000)
      gate.release()
      deleted.get(60, TimeUnit.SECONDS).isAcknowledged shouldBe true
      eventually(30.seconds)(!aspenIndexExists(name) &&
        AspenDeletions.get(cluster.state().metadata.getProject(ProjectId.DEFAULT)).pending.isEmpty) shouldBe true

  atest("the target's node lost right after the move: failover from the target"):
    withHooks(3): cluster =>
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
    withHooks(3): cluster =>
      val (source, target) = setUp(cluster, "source-lost", 20, offMaster = true)
      val before = term(cluster, "source-lost")
      // Held after the swap: the source has released write.lock, the target has not taken it
      val gate = Gate()
      Relocation.beforeHandoff = only(cluster, "source-lost")(gate.hold())
      move(cluster, "source-lost", 0, source, target)
      gate.awaitReached()
      try cluster.crashNode(source)
      finally gate.release()
      waitForSettled(cluster, "source-lost")
      term(cluster, "source-lost") should be > before
      refreshedCount(cluster, "source-lost") shouldBe 20
      indexDocs(cluster, "source-lost", 20 until 25)
      count(cluster, "source-lost") shouldBe 25
