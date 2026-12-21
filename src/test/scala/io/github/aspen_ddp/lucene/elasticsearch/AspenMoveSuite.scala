package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import io.github.aspen_ddp.lucene.elasticsearch.RelocationHooks.{Gate, Point}
import org.elasticsearch.action.admin.cluster.reroute.{ClusterRerouteRequest, TransportClusterRerouteAction}
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.cluster.{ClusterState, ClusterStateTaskListener, SimpleBatchedExecutor}
import org.elasticsearch.cluster.metadata.{Metadata, NodesShutdownMetadata, ProjectId, SingleNodeShutdownMetadata}
import org.elasticsearch.common.Priority
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.Tuple
import org.elasticsearch.index.engine.Engine
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.index.shard.IndexShard
import org.elasticsearch.indices.IndicesService
import org.elasticsearch.indices.recovery.RecoveryState

import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** Copy-free primary relocation: a started primary of an Aspen index moves (a reroute `move`, an exclusion filter, the
  * balancer, a node replacement) by handing its Aspen index over to the target
  * (`TransportAspenPrimaryRelocationAction`), copying nothing, at the same primary term, while clients index and
  * search. A plain index still relocates by copying files. Replicas move too (`AspenReplicaSuite`)
  */
class AspenMoveSuite extends AspenElasticsearchSuite:
  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private def placement(cluster: TestCluster, index: String, shards: Int): Seq[Int] =
    (0 until shards).map(cluster.nodeOf(index, _))

  /** The recoveries of `index`'s primaries whose target is node `node` */
  private def primaryRecoveriesOn(cluster: TestCluster, index: String, node: Int): Seq[RecoveryState] =
    cluster.client(cluster.master).admin().indices().prepareRecoveries(index).get().shardRecoveryInfos().get(index)
      .asScala.toSeq.map(_.recoveryState)
      .filter(r => r.getPrimary && r.getTargetNode.getId == cluster.nodeId(node))

  /** Asserts every primary of `index` on node `node` arrived by a relocation that copied nothing */
  private def relocatedCopyingNothing(cluster: TestCluster, index: String, node: Int): Unit =
    val recoveries = primaryRecoveriesOn(cluster, index, node)
    recoveries should not be empty
    for r <- recoveries do
      withClue(s"${r.getShardId} on ${cluster.nodeName(node)}: "):
        r.getRecoverySource.getType shouldBe org.elasticsearch.cluster.routing.RecoverySource.Type.PEER
        r.getStage shouldBe RecoveryState.Stage.DONE
        r.getIndex.recoveredBytes shouldBe 0L
        r.getIndex.recoveredFileCount shouldBe 0

  private def refreshedCount(cluster: TestCluster, index: String): Long =
    cluster.client(cluster.master).admin().indices().prepareRefresh(index).get()
    count(cluster, index)

  /** Runs `body`, the documents of `index` counted all along by searches through node `node`'s client: none of them
    * may fail or find fewer than `atLeast` documents. The number of searches run
    */
  private def searchingThroughout(cluster: TestCluster, index: String, node: Int, atLeast: Long)(body: => Unit): Long =
    val failures = ConcurrentLinkedQueue[String]()
    val searches = AtomicLong()
    @volatile var running = true
    val thread = new Thread((() =>
      while running do
        try
          val r = cluster.client(node).prepareSearch(index).setSize(0).setTrackTotalHits(true).get(timeout)
          if r.getFailedShards != 0 then failures.add(s"failed shards: ${r.getShardFailures.asScala.mkString(", ")}")
          else if r.getHits.getTotalHits.value() < atLeast then failures.add(s"found ${r.getHits.getTotalHits}")
          searches.incrementAndGet()
        catch case e: Exception => failures.add(e.toString)): Runnable, s"searcher-$index")
    thread.start()
    try body
    finally
      running = false
      thread.join(TestCluster.Timeout.toMillis)
    withClue(s"${failures.asScala.take(3).mkString("; ")}: "):
      failures.size shouldBe 0
    searches.get()

  atest("a reroute move relocates an Aspen primary copy-free while a client indexes"):
    withAspenCluster(2): cluster =>
      create(cluster, "moved", aspenIndex(1))
      val source = cluster.nodeOf("moved", 0)
      val target = cluster.running.find(_ != source).get
      val before = term(cluster, "moved")
      indexing(cluster, "moved", cluster.master): indexer =>
        indexer.await(20)
        move(cluster, "moved", 0, source, target)
        waitForSettled(cluster, "moved", MoveWhileIndexingTimeout)
        indexer.await(20)
        indexer.verify()
      cluster.nodeOf("moved", 0) shouldBe target
      relocatedCopyingNothing(cluster, "moved", target)
      term(cluster, "moved") shouldBe before
      shardOn(cluster, target, "moved").withEngine[Engine](e => e) shouldBe a[AspenPrimaryEngine]
      // The source released write.lock before the hand-off: the target took it at once, never waiting out the
      // directory's lockWait (4 s here). That the source wrote nothing once the target held it is not checked here: it
      // holds by construction, as the source's engine was swapped, before the release, for an `AspenSearchEngine`,
      // which opens no `IndexWriter` and refuses every write (`AspenEngineSwapSuite`)
      val waits = TestAspenSystems.writeLockWaits(cluster.systemId.get, cluster.nodeName(target))
      waits should not be empty
      all(waits) should be < 1.second

  atest("the same with a search replica: the replica finds every document, wait_for reaches it"):
    withAspenCluster(3): cluster =>
      create(cluster, "moved", aspenIndex(1, "index.number_of_replicas" -> "1"))
      val source = cluster.nodeOf("moved", 0)
      val replica = shardsOf(cluster, "moved").find(!_.primary).map(s =>
        cluster.running.find(cluster.nodeId(_) == s.currentNodeId).get).get
      val target = cluster.running.find(n => n != source && n != replica).get
      val before = term(cluster, "moved")
      val acked = indexing(cluster, "moved", cluster.master): indexer =>
        indexer.await(20)
        move(cluster, "moved", 0, source, target)
        waitForSettled(cluster, "moved", MoveWhileIndexingTimeout)
        indexer.await(20)
        indexer.verify()
        indexer.acked.size.toLong
      cluster.nodeOf("moved", 0) shouldBe target
      relocatedCopyingNothing(cluster, "moved", target)
      term(cluster, "moved") shouldBe before
      def onReplica(query: org.elasticsearch.index.query.QueryBuilder) =
        cluster.client(cluster.master).prepareSearch("moved")
          .setPreference(s"_shards:0|_only_nodes:${cluster.nodeId(replica)}")
          .setQuery(query).setSize(0).setTrackTotalHits(true).get().getHits.getTotalHits.value()
      onReplica(QueryBuilders.matchAllQuery()) shouldBe acked
      cluster.client(cluster.master).prepareIndex("moved").setId("after").setSource("n", -1)
        .setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL).get(timeout)
      onReplica(QueryBuilders.idsQuery().addIds("after")) shouldBe 1

  atest("an exclusion filter moves every Aspen primary off a node"):
    withAspenCluster(2): cluster =>
      val first = cluster.running.head
      val other = cluster.running.find(_ != first).get
      create(cluster, "excluded", aspenIndex(3, "index.routing.allocation.require._name" -> cluster.nodeName(first)))
      placement(cluster, "excluded", 3).distinct shouldBe Seq(first)
      indexDocs(cluster, "excluded", 0 until 30)
      cluster.client(cluster.master).admin().indices().prepareUpdateSettings("excluded")
        .setSettings(Settings.builder().putNull("index.routing.allocation.require._name")
          .put("index.routing.allocation.exclude._name", cluster.nodeName(first))).get()
      waitForSettled(cluster, "excluded")
      placement(cluster, "excluded", 3).distinct shouldBe Seq(other)
      val recoveries = primaryRecoveriesOn(cluster, "excluded", other)
      recoveries.map(_.getShardId.id).toSet shouldBe Set(0, 1, 2)
      relocatedCopyingNothing(cluster, "excluded", other)
      refreshedCount(cluster, "excluded") shouldBe 30
      indexDocs(cluster, "excluded", 30 until 40)
      count(cluster, "excluded") shouldBe 40

  atest("rebalancing spreads crowded Aspen primaries after a node joins"):
    withAspenCluster(3): cluster =>
      cluster.stopNode(2)
      val first = cluster.running.head
      create(cluster, "crowded", aspenIndex(6, "index.routing.allocation.require._name" -> cluster.nodeName(first)))
      indexDocs(cluster, "crowded", 0 until 60)
      placement(cluster, "crowded", 6).distinct shouldBe Seq(first)
      cluster.client(cluster.master).admin().indices().prepareUpdateSettings("crowded")
        .setSettings(Settings.builder().putNull("index.routing.allocation.require._name")).get()
      cluster.startNode(2)
      eventually(60.seconds)(placement(cluster, "crowded", 6).groupBy(identity).values.map(_.size).toSet ==
        Set(2)).shouldBe(true)
      waitForSettled(cluster, "crowded")
      for node <- cluster.running if node != first do
        relocatedCopyingNothing(cluster, "crowded", node)
      refreshedCount(cluster, "crowded") shouldBe 60
      indexDocs(cluster, "crowded", 60 until 70)
      count(cluster, "crowded") shouldBe 70

  atest("a node replacement moves Aspen primaries"):
    withAspenCluster(2): cluster =>
      val replaced = cluster.running.head
      val replacement = cluster.running.find(_ != replaced).get
      create(cluster, "replaced", aspenIndex(2, "index.routing.allocation.require._name" ->
        cluster.nodeName(replaced)))
      indexDocs(cluster, "replaced", 0 until 20)
      placement(cluster, "replaced", 2).distinct shouldBe Seq(replaced)
      // The replacement first, so the balancer, free once the filter goes, does not spread them on its own
      replace(cluster, replaced, replacement)
      cluster.client(cluster.master).admin().indices().prepareUpdateSettings("replaced")
        .setSettings(Settings.builder().putNull("index.routing.allocation.require._name")).get()
      eventually(60.seconds)(placement(cluster, "replaced", 2).distinct == Seq(replacement)).shouldBe(true)
      waitForSettled(cluster, "replaced")
      relocatedCopyingNothing(cluster, "replaced", replacement)
      refreshedCount(cluster, "replaced") shouldBe 20

  atest("moving twice in a row leaves no handed-off record behind"):
    withAspenCluster(2): cluster =>
      create(cluster, "twice", aspenIndex(1))
      val first = cluster.nodeOf("twice", 0)
      val second = cluster.running.find(_ != first).get
      val before = term(cluster, "twice")
      indexDocs(cluster, "twice", 0 until 10)
      // Each move's source is marked, then closed as the move ends: once its node holds no copy of the index, its
      // store's mark must be gone. The test keeps the store, so the weak set cannot lose a leaked mark to a GC
      def moveAndCheck(from: Int, to: Int): Unit =
        val store = shardOn(cluster, from, "twice").store()
        move(cluster, "twice", 0, from, to)
        waitForSettled(cluster, "twice")
        val index = cluster.state().metadata.getProject(ProjectId.DEFAULT).index("twice").getIndex
        withClue(s"${cluster.nodeName(from)} still holds the index: "):
          eventually(30.seconds)(!cluster.node(from).injector().getInstance(classOf[IndicesService]).hasIndex(index))
            .shouldBe(true)
        withClue(s"the mark of the store ${cluster.nodeName(from)} closed: "):
          AspenHandoffs.isMarked(store) shouldBe false
      moveAndCheck(first, second)
      indexDocs(cluster, "twice", 10 until 20)
      moveAndCheck(second, first)
      cluster.nodeOf("twice", 0) shouldBe first
      val shard = shardOn(cluster, first, "twice")
      AspenHandoffs.isMarked(shard.store()) shouldBe false
      shard.withEngine[Engine](e => e) shouldBe a[AspenPrimaryEngine]
      indexDocs(cluster, "twice", 20 until 30)
      count(cluster, "twice") shouldBe 30
      term(cluster, "twice") shouldBe before

  atest("an index with refresh_interval -1 keeps unflushed documents across a move"):
    withAspenCluster(2): cluster =>
      create(cluster, "unrefreshed", aspenIndex(1, "index.refresh_interval" -> "-1"))
      val source = cluster.nodeOf("unrefreshed", 0)
      val target = cluster.running.find(_ != source).get
      for i <- 0 until 15 do
        cluster.client(cluster.master).prepareIndex("unrefreshed").setId(s"$i").setSource("n", i).get(timeout)
      move(cluster, "unrefreshed", 0, source, target)
      waitForSettled(cluster, "unrefreshed")
      relocatedCopyingNothing(cluster, "unrefreshed", target)
      refreshedCount(cluster, "unrefreshed") shouldBe 15

  atest("the hand-off's flush under the block finds nothing indexed before the move left to commit"):
    withAspenCluster(2): cluster =>
      val hooks = RelocationHooks.Registrations()
      try
        create(cluster, "preflushed", aspenIndex(1, "index.refresh_interval" -> "-1"))
        val source = cluster.nodeOf("preflushed", 0)
        val target = cluster.running.find(_ != source).get
        val bulk = cluster.client(cluster.master).prepareBulk()
        for i <- 0 until 500 do
          bulk.add(new IndexRequest("preflushed").id(s"$i").source(Map[String, Any]("n" -> i).asJava))
        bulk.get(timeout).hasFailures shouldBe false
        def committed(shard: IndexShard) =
          shard.commitStats().getUserData.get(SequenceNumbers.LOCAL_CHECKPOINT_KEY).toLong
        val before = shardOn(cluster, source, "preflushed")
        committed(before) should be < before.getLocalCheckpoint
        // (committed, processed) local checkpoints as the hand-off's flush begins, every permit held
        val underBlock = new java.util.concurrent.atomic.AtomicReference[(Long, Long)]()
        hooks.on(Point.BeforePrepareForHandoff, cluster, "preflushed"):
          val shard = shardOn(cluster, source, "preflushed")
          underBlock.set((committed(shard), shard.getLocalCheckpoint))
        move(cluster, "preflushed", 0, source, target)
        waitForSettled(cluster, "preflushed")
        underBlock.get shouldBe ((499L, 499L))
        relocatedCopyingNothing(cluster, "preflushed", target)
        refreshedCount(cluster, "preflushed") shouldBe 500
      finally hooks.reset()

  // A measurement, not a check: canceled unless ASPEN_MEASURE_RELOCATION=true (the tests run in a forked JVM, which
  // inherits the environment). Prints the median hand-off flush and write pause of moves with and without the pre-flush
  atest("measure: the write pause of a move with and without the pre-flush"):
    assume(sys.env.get("ASPEN_MEASURE_RELOCATION").contains("true"))
    val docs = 20000
    val runs = 3
    withAspenCluster(2): cluster =>
      def moveOnce(name: String, skip: Boolean): TransportAspenPrimaryRelocationAction.HandoffTimings =
        create(cluster, name, aspenIndex(1, "index.refresh_interval" -> "-1"))
        for from <- 0 until docs by 5000 do
          val bulk = cluster.client(cluster.master).prepareBulk()
          for i <- from until from + 5000 do
            bulk.add(new IndexRequest(name).id(s"$i").source(Map[String, Any]("n" -> i).asJava))
          bulk.get(timeout).hasFailures shouldBe false
        val hooks = RelocationHooks.Registrations()
        val result = new CompletableFuture[TransportAspenPrimaryRelocationAction.HandoffTimings]()
        if skip then hooks.skipPreFlush(cluster, name)
        hooks.onTimings(cluster, name)(t => result.complete(t): Unit)
        try
          val source = cluster.nodeOf(name, 0)
          val target = cluster.running.find(_ != source).get
          move(cluster, name, 0, source, target)
          waitForSettled(cluster, name)
          cluster.nodeOf(name, 0) shouldBe target
          refreshedCount(cluster, name) shouldBe docs
          val timings = result.get(TestCluster.Timeout.toMillis, TimeUnit.MILLISECONDS)
          // One index at a time: with several, the balancer would undo the next move
          cluster.client(cluster.master).admin().indices().prepareDelete(name).get(timeout)
          timings
        finally hooks.reset()
      def ms(nanos: Long) = if nanos < 0 then "-" else f"${nanos / 1e6}%.1f ms"
      def median(xs: Seq[Long]) = xs.sorted.apply(xs.size / 2)
      val modes = Seq("without the pre-flush" -> true, "with the pre-flush" -> false)
      for (label, skip) <- modes do
        val prefix = if skip then "measured-skipped" else "measured-preflushed"
        val timings = (0 until runs).map(r => moveOnce(s"$prefix-$r", skip))
        println(s"MEASURE $label ($docs documents, $runs runs): hand-off flush median " +
          s"${ms(median(timings.map(_.handoffFlush)))}, write pause median ${ms(median(timings.map(_.pause)))}, " +
          s"pre-flush median ${ms(median(timings.map(_.preFlush)))}; all: $timings")
      modes.size shouldBe 2

  atest("a timings consumer that throws does not keep the relocation from completing"):
    withAspenCluster(2): cluster =>
      val hooks = RelocationHooks.Registrations()
      try
        create(cluster, "reported", aspenIndex(1))
        indexDocs(cluster, "reported", 0 until 10)
        val source = cluster.nodeOf("reported", 0)
        val target = cluster.running.find(_ != source).get
        val reports = new java.util.concurrent.atomic.AtomicInteger()
        hooks.onTimings(cluster, "reported"): _ =>
          reports.incrementAndGet()
          throw new IllegalStateException("test: the timings consumer failed")
        move(cluster, "reported", 0, source, target)
        waitForSettled(cluster, "reported")
        cluster.nodeOf("reported", 0) shouldBe target
        reports.get shouldBe 1
        indexDocs(cluster, "reported", 10 until 20)
        count(cluster, "reported") shouldBe 20
      finally hooks.reset()

  atest("a realtime get of a fresh document right after the move finds it"):
    withAspenCluster(2): cluster =>
      create(cluster, "fresh", aspenIndex(1, "index.refresh_interval" -> "-1"))
      val source = cluster.nodeOf("fresh", 0)
      val target = cluster.running.find(_ != source).get
      cluster.client(source).prepareIndex("fresh").setId("before").setSource("n", 1).get(timeout)
      move(cluster, "fresh", 0, source, target)
      waitForSettled(cluster, "fresh")
      cluster.client(source).prepareIndex("fresh").setId("after").setSource("n", 2).get(timeout)
      Seq("before", "after").filterNot(id =>
        cluster.client(source).prepareGet("fresh", id).setRealtime(true).get(timeout).isExists) shouldBe empty

  atest("searches keep answering on the source during the hand-off"):
    withAspenCluster(2): cluster =>
      val hooks = RelocationHooks.Registrations()
      try
        create(cluster, "searched", aspenIndex(1))
        val source = cluster.nodeOf("searched", 0)
        val target = cluster.running.find(_ != source).get
        indexDocs(cluster, "searched", 0 until 25)
        def onSource(): Long =
          val r = cluster.client(cluster.master).prepareSearch("searched")
            .setPreference(s"_only_nodes:${cluster.nodeId(source)}").setSize(0).setTrackTotalHits(true).get(timeout)
          r.getFailedShards shouldBe 0
          r.getHits.getTotalHits.value()
        def sourceEngine = shardOn(cluster, source, "searched").withEngine[Engine](e => e)
        val swapped = Gate()
        val handedOff = Gate()
        hooks.on(Point.BeforeHandoff, cluster, "searched")(swapped.hold())
        hooks.on(Point.AfterStartReply, cluster, "searched")(handedOff.hold())
        val searches = searchingThroughout(cluster, "searched", source, 25):
          move(cluster, "searched", 0, source, target)
          // Swapped, the hand-off not sent yet: the source holds every permit, and its engine is a search engine
          swapped.awaitReached()
          try
            sourceEngine shouldBe a[AspenSearchEngine]
            onSource() shouldBe 25
          finally swapped.release()
          // Handed off: the target has the primary, and the cluster state still routes to the source
          handedOff.awaitReached()
          try
            sourceEngine shouldBe a[AspenSearchEngine]
            shardsOf(cluster, "searched").find(_.primary).get.currentNodeId shouldBe cluster.nodeId(source)
            onSource() shouldBe 25
          finally handedOff.release()
          waitForSettled(cluster, "searched")
        relocatedCopyingNothing(cluster, "searched", target)
        searches should be > 0L
        cluster.nodeOf("searched", 0) shouldBe target
      finally hooks.reset()

  atest("a non-Aspen index on the same cluster still relocates by copying files"):
    withAspenCluster(2): cluster =>
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 1)
        .put("index.number_of_replicas", 0).build())
      indexDocs(cluster, "plain", 0 until 10)
      cluster.client().admin().indices().prepareFlush("plain").get()
      val source = cluster.nodeOf("plain", 0)
      val target = cluster.running.find(_ != source).get
      move(cluster, "plain", 0, source, target)
      waitForSettled(cluster, "plain")
      val recoveries = primaryRecoveriesOn(cluster, "plain", target)
      recoveries should have size 1
      recoveries.head.getIndex.recoveredFileCount should be > 0
      recoveries.head.getIndex.recoveredBytes should be > 0L
      count(cluster, "plain") shouldBe 10

  /** Registers node `replaced`'s replacement by node `replacement` in the cluster state, as the shutdown API's
    * `REPLACE` does, then reroutes
    */
  private def replace(cluster: TestCluster, replaced: Int, replacement: Int): Unit =
    val done = CompletableFuture[Void]()
    abstract class Put extends ClusterStateTaskListener
    val executor = new SimpleBatchedExecutor[Put, Void]:
      override def executeTask(task: Put, state: ClusterState): Tuple[ClusterState, Void] =
        val shutdowns = state.metadata.custom(NodesShutdownMetadata.TYPE, NodesShutdownMetadata.EMPTY)
        val entry = SingleNodeShutdownMetadata.builder().setNodeId(cluster.nodeId(replaced))
          .setNodeEphemeralId(state.nodes.get(cluster.nodeId(replaced)).getEphemeralId)
          .setType(SingleNodeShutdownMetadata.Type.REPLACE).setReason("test")
          .setStartedAtMillis(System.currentTimeMillis)
          .setTargetNodeName(cluster.nodeName(replacement)).build()
        Tuple.tuple(ClusterState.builder(state).metadata(Metadata.builder(state.metadata)
          .putCustom(NodesShutdownMetadata.TYPE, shutdowns.putSingleNodeMetadata(entry))).build(), null)
      override def taskSucceeded(task: Put, result: Void): Unit = done.complete(null): Unit
    cluster.clusterService(cluster.master).createTaskQueue("test-replace", Priority.NORMAL, executor)
      .submitTask("replace", new Put:
        override def onFailure(e: Exception): Unit = done.completeExceptionally(e): Unit, null)
    done.get(30, TimeUnit.SECONDS)
    cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE,
      new ClusterRerouteRequest(timeout, timeout)).get()
