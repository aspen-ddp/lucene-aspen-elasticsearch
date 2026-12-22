package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenIndex, NoSuchIndex}
import org.elasticsearch.action.admin.cluster.reroute.{ClusterRerouteRequest, TransportClusterRerouteAction}
import org.elasticsearch.action.admin.indices.refresh.RefreshRequest
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsRequest
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.action.termvectors.{EnsureDocsSearchableAction, TermVectorsRequest}
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.cluster.routing.{IndexRouting, ShardRouting}
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand
import org.elasticsearch.common.Priority
import org.elasticsearch.common.settings.Settings
import org.apache.lucene.index.Term
import org.apache.lucene.search.TermQuery
import org.elasticsearch.index.engine.Engine
import org.elasticsearch.index.mapper.{IdFieldMapper, Uid}
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.index.shard.IndexShard
import org.elasticsearch.transport.TransportService
import org.elasticsearch.indices.IndicesService
import org.elasticsearch.indices.recovery.RecoveryState

import org.scalatest.Assertion

import java.io.IOException
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Try, Using}

/** Copy-free search replicas of Aspen indices on a cluster of in-process nodes: their roles, their recovery (an open,
  * copying nothing), what they show and when, replica count changes, moves and failures (a replica's node, the
  * primary's node, Aspen unreachable for one node), closing, deleting and restoring indices with replicas, and that a
  * plain index keeps Elasticsearch's own replicas
  */
class AspenReplicaSuite extends AspenElasticsearchSuite:
  import AspenClusterOps.*

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private def aspen(replicas: Int, extra: (String, String)*): Settings =
    aspenIndex(1, (("index.number_of_replicas" -> replicas.toString) +: extra)*)

  /** The running node holding `shard` */
  private def nodeOf(cluster: TestCluster, shard: ShardRouting): Int =
    cluster.running.find(cluster.nodeId(_) == shard.currentNodeId)
      .getOrElse(fail(s"$shard is on no running node"))

  /** The nodes holding a replica of `index`'s shard 0 */
  private def replicaNodes(cluster: TestCluster, index: String): Seq[Int] =
    shardsOf(cluster, index).filterNot(_.primary).map(nodeOf(cluster, _))

  /** How many documents with id `id` a search on node `node`'s copy of shard 0 finds */
  private def foundOn(cluster: TestCluster, node: Int, index: String, id: String): Long =
    cluster.client(cluster.master).prepareSearch(index)
      .setPreference(s"_shards:0|_only_nodes:${cluster.nodeId(node)}")
      .setQuery(QueryBuilders.idsQuery().addIds(id)).setSize(0).setTrackTotalHits(true).get()
      .getHits.getTotalHits.value()

  private def put(cluster: TestCluster, index: String, id: String,
                  refresh: WriteRequest.RefreshPolicy = WriteRequest.RefreshPolicy.NONE): Unit =
    cluster.client(cluster.master).prepareIndex(index).setId(id).setSource("body", s"hello $id")
      .setRefreshPolicy(refresh).get(timeout)

  private def setReplicas(cluster: TestCluster, index: String, replicas: Int): Unit =
    cluster.client().admin().indices().prepareUpdateSettings(index)
      .setSettings(Settings.builder().put("index.number_of_replicas", replicas)).get()
    cluster.waitForGreen(index)

  /** Each copy's recovery state of `index`, by whether it is the primary (asked of a running node: node 0 may be down) */
  private def recoveries(cluster: TestCluster, index: String): Seq[RecoveryState] =
    cluster.client(cluster.running.head).admin().indices().prepareRecoveries(index).get().shardRecoveryInfos().get(index).asScala.toSeq
      .map(_.recoveryState)

  /** The message of the `IllegalArgumentException` `request` fails with, under any wrapping */
  private def refusal(request: => Any): String =
    val e = intercept[Exception](request)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
      .collectFirst { case iae: IllegalArgumentException => iae.getMessage }
      .getOrElse(throw e)

  /** Polls `condition` until it holds or `within` passes; whether it held */
  private def eventually(within: FiniteDuration)(condition: => Boolean): Boolean =
    val deadline = System.nanoTime() + within.toNanos
    var held = condition
    while !held && System.nanoTime() < deadline do
      Thread.sleep(50)
      held = condition
    held

  /** How many documents a search on node `node`'s copy of shard 0 finds */
  private def countOn(cluster: TestCluster, node: Int, index: String): Long =
    cluster.client(cluster.master).prepareSearch(index)
      .setPreference(s"_shards:0|_only_nodes:${cluster.nodeId(node)}")
      .setSize(0).setTrackTotalHits(true).get()
      .getHits.getTotalHits.value()

  /** The running node holding `index`'s primary of shard 0 */
  private def primaryNode(cluster: TestCluster, index: String): Int =
    shardsOf(cluster, index).find(_.primary).map(nodeOf(cluster, _)).get

  /** Waits until `index` is green with no relocation under way, every task queued so far run by the master */
  private def settled(cluster: TestCluster, index: String): Unit =
    val health = cluster.client(cluster.master).admin().cluster().prepareHealth(timeout, index)
      .setWaitForGreenStatus().setWaitForNoRelocatingShards(true).setWaitForNoInitializingShards(true)
      .setWaitForEvents(Priority.LANGUID).get()
    withClue(s"$index: ${health.getStatus}, ${health.getRelocatingShards} relocating: "):
      health.isTimedOut shouldBe false

  /** Node `node`'s copy of `index`'s shard `shard` */
  private def shardOn(cluster: TestCluster, node: Int, index: String, shard: Int = 0): IndexShard =
    cluster.node(node).injector().getInstance(classOf[IndicesService]).indexServiceSafe(
      cluster.state().metadata.getProject(ProjectId.DEFAULT).index(index).getIndex).getShard(shard)

  /** Whether the reader of node `node`'s engine of `index`'s shard 0 shows document `id`, read without a search (which
    * would mark the shard searched, or wait for a refresh)
    */
  private def shownByEngine(cluster: TestCluster, node: Int, index: String, id: String): Boolean =
    val engine = shardOn(cluster, node, index).getEngineOrNull
    Using.resource(engine.acquireSearcher("test", Engine.SearcherScope.EXTERNAL)): searcher =>
      searcher.count(new TermQuery(new Term(IdFieldMapper.NAME, Uid.encodeId(id)))) == 1

  /** The search engine of node `node`'s replica of `index`'s shard 0 */
  private def searchEngineOn(cluster: TestCluster, node: Int, index: String): AspenSearchEngine =
    cluster.node(node).injector().getInstance(classOf[IndicesService]).indexServiceSafe(
      cluster.state().metadata.getProject(ProjectId.DEFAULT).index(index).getIndex).getShard(0).getEngineOrNull match
      case e: AspenSearchEngine => e
      case other => fail(s"${cluster.nodeName(node)}'s copy of $index runs $other, not an AspenSearchEngine")

  private def aspenIndexExists(name: String): Boolean =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)) match
      case Failure(_: NoSuchIndex) => false
      case Failure(e) => throw e
      case _ => true

  /** Asserts the replica of `index` on `node` recovered copying nothing */
  private def recoveredCopyingNothing(cluster: TestCluster, index: String, node: Int): Unit =
    val r = recoveries(cluster, index).filter(r => !r.getPrimary && r.getTargetNode.getId == cluster.nodeId(node))
    r should have size 1
    withClue(s"${r.head.getShardId} on ${cluster.nodeName(node)}: "):
      r.head.getStage shouldBe RecoveryState.Stage.DONE
      r.head.getIndex.recoveredBytes shouldBe 0
      r.head.getIndex.recoveredFileCount shouldBe 0

  atest("an Aspen index with 2 replicas goes green, its replicas SEARCH_ONLY, recovered copying nothing"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(2))
      val shards = shardsOf(cluster, "aspen")
      shards.filter(_.primary).map(_.role) shouldBe Seq(ShardRouting.Role.DEFAULT)
      shards.filterNot(_.primary).map(_.role) shouldBe Seq.fill(2)(ShardRouting.Role.SEARCH_ONLY)
      val replicas = recoveries(cluster, "aspen").filterNot(_.getPrimary)
      replicas should have size 2
      for r <- replicas do
        withClue(s"${r.getShardId} on ${r.getTargetNode.getName}: "):
          r.getRecoverySource.getType shouldBe org.elasticsearch.cluster.routing.RecoverySource.Type.PEER
          r.getStage shouldBe RecoveryState.Stage.DONE
          r.getIndex.recoveredBytes shouldBe 0
          r.getIndex.recoveredFileCount shouldBe 0
          r.getIndex.totalRecoverFiles shouldBe 0
      succeed

  atest("no replica's directory obtains write.lock or sets a token"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(2))
      indexDocs(cluster, "aspen", 0 until 20)
      cluster.client().admin().indices().prepareRefresh("aspen").get()
      cluster.client().admin().indices().prepareFlush("aspen").get()
      val name = AspenDirectoryFactory.indexName(cluster.indexUUID("aspen"), 0)
      val system = cluster.systemId.get
      for node <- replicaNodes(cluster, "aspen") do
        withClue(s"${cluster.nodeName(node)}: "):
          val dirs = TestAspenSystems.openDirectories(system, cluster.nodeName(node))
            .filter(_.aspenDirectory.index.name == name)
          dirs should have size 1
          dirs.head.obtainedWriteLock shouldBe false
          dirs.head.aspenDirectory.lockToken shouldBe 0
          TestAspenSystems.writeLockWaits(system, cluster.nodeName(node)) shouldBe empty
      val primary = shardsOf(cluster, "aspen").find(_.primary).map(nodeOf(cluster, _)).get
      TestAspenSystems.openDirectories(system, cluster.nodeName(primary))
        .filter(_.aspenDirectory.index.name == name).map(_.obtainedWriteLock) shouldBe Seq(true)

  atest("each replica finds documents after _refresh, refresh=true and refresh=wait_for"):
    withAspenCluster(3): cluster =>
      // No scheduled refresh: only the explicit ones can show the documents
      create(cluster, "aspen", aspen(2, "index.refresh_interval" -> "-1"))
      val replicas = replicaNodes(cluster, "aspen")
      replicas should have size 2
      put(cluster, "aspen", "a")
      for node <- replicas do foundOn(cluster, node, "aspen", "a") shouldBe 0
      cluster.client().admin().indices().refresh(new RefreshRequest("aspen")).get()
      for node <- replicas do foundOn(cluster, node, "aspen", "a") shouldBe 1
      put(cluster, "aspen", "b", WriteRequest.RefreshPolicy.IMMEDIATE)
      for node <- replicas do foundOn(cluster, node, "aspen", "b") shouldBe 1
      // With no scheduled refresh, a wait_for write waits until something refreshes: no refresh listener slots make
      // the primary refresh at once, after which the write must still reach the replicas (fork change 4)
      cluster.client().admin().indices().prepareUpdateSettings("aspen")
        .setSettings(Settings.builder().put("index.max_refresh_listeners", 0)).get()
      put(cluster, "aspen", "c", WriteRequest.RefreshPolicy.WAIT_UNTIL)
      for node <- replicas do foundOn(cluster, node, "aspen", "c") shouldBe 1
      succeed

  atest("without an explicit refresh, a replica shows new documents within 5 refresh intervals"):
    withAspenCluster(3): cluster =>
      // A replica shows a document after the primary's scheduled refresh published it and its own then polled: two
      // intervals at most, and the other three are slack for the whole test run's parallel load (with 1 s intervals
      // it stretched to 3.9 s; with 2 s intervals, to 8.1 s)
      val interval = 2.seconds
      create(cluster, "aspen", aspen(2, "index.refresh_interval" -> s"${interval.toSeconds}s"))
      val replicas = replicaNodes(cluster, "aspen")
      put(cluster, "aspen", "a")
      val start = System.nanoTime()
      for node <- replicas do
        withClue(s"${cluster.nodeName(node)}: "):
          val left = (interval * 5 - (System.nanoTime() - start).nanos).max(Duration.Zero)
          eventually(left)(foundOn(cluster, node, "aspen", "a") == 1) shouldBe true
      succeed

  atest("realtime get, multi-get and term vectors on a replica see an unrefreshed document"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(2, "index.refresh_interval" -> "-1"))
      val node = replicaNodes(cluster, "aspen").head
      val preference = s"_only_nodes:${cluster.nodeId(node)}"
      val client = cluster.client(cluster.master)
      def unrefreshed(id: String): Unit =
        put(cluster, "aspen", id)
        foundOn(cluster, node, "aspen", id) shouldBe 0
      unrefreshed("get")
      client.prepareGet("aspen", "get").setPreference(preference).setRealtime(true).get().isExists shouldBe true
      unrefreshed("mget")
      val mget = client.prepareMultiGet().add("aspen", "mget").setPreference(preference).setRealtime(true).get()
      mget.getResponses()(0).getFailure shouldBe null
      mget.getResponses()(0).getResponse.isExists shouldBe true
      unrefreshed("tv")
      val tv = client.prepareTermVectors("aspen", "tv").setPreference(preference).setRealtime(true).get()
      tv.isExists shouldBe true
      unrefreshed("mtv")
      val mtv = client.prepareMultiTermVectors()
        .add(new TermVectorsRequest("aspen", "mtv").preference(preference).realtime(true)).get()
      mtv.getResponses()(0).getFailure shouldBe null
      mtv.getResponses()(0).getResponse.isExists shouldBe true

  atest("a refresh=wait_for write that forces no refresh returns once each replica's search sees it"):
    withAspenCluster(3): cluster =>
      // The scheduled refresh is what the write waits for: the primary's, then the replicas told of it (fork change 13)
      create(cluster, "aspen", aspen(2, "index.refresh_interval" -> "1s"))
      val replicas = replicaNodes(cluster, "aspen")
      replicas should have size 2
      for i <- 0 until 3 do
        val id = s"w$i"
        val response = cluster.client(cluster.master).prepareIndex("aspen").setId(id).setSource("body", s"hello $id")
          .setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL).get(timeout)
        response.forcedRefresh() shouldBe false
        for node <- replicas do
          withClue(s"$id on ${cluster.nodeName(node)}: "):
            foundOn(cluster, node, "aspen", id) shouldBe 1
      succeed

  atest("realtime term vectors on a replica of shard 1 make the document searchable through that shard's primary, " +
      "on another node"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspenIndex(2, "index.number_of_replicas" -> "1", "index.refresh_interval" -> "-1"))
      // The request loses its shard number on the wire: no node takes it over the network, so none can refresh shard 0
      // in its place. The hop to the primary's node is the shard refresh, which carries the whole shard id
      for node <- cluster.running do
        withClue(s"${cluster.nodeName(node)}: "):
          cluster.node(node).injector().getInstance(classOf[TransportService])
            .getRequestHandler(EnsureDocsSearchableAction.TYPE.name()) shouldBe null
      val routing = IndexRouting.fromIndexMetadata(
        cluster.state().metadata.getProject(ProjectId.DEFAULT).index("aspen"))
      val id = Iterator.from(0).map(i => s"tv-$i").find(routing.getShard(_, null) == 1).get
      val copies = shardsOf(cluster, "aspen").filter(_.id == 1)
      val replica = nodeOf(cluster, copies.find(!_.primary).get)
      nodeOf(cluster, copies.find(_.primary).get) should not be replica
      put(cluster, "aspen", id)
      val client = cluster.client(cluster.master)
      val unrefreshed = client.prepareSearch("aspen").setPreference(s"_shards:1|_only_nodes:${cluster.nodeId(replica)}")
        .setQuery(QueryBuilders.idsQuery().addIds(id)).setSize(0).setTrackTotalHits(true).get()
      unrefreshed.getHits.getTotalHits.value() shouldBe 0
      // The request runs on the replica's node, which sends the refresh of shard 1 (not shard 0) to its primary
      val tv = client.prepareTermVectors("aspen", id).setPreference(s"_only_nodes:${cluster.nodeId(replica)}")
        .setRealtime(true).get()
      tv.isExists shouldBe true

  atest("the balancer moves a replica to a new node, copying nothing, and it searches there"):
    // Only replicas may be rebalanced, so the new node's share is a replica: the balancer moving a primary is
    // `AspenMoveSuite`'s
    val replicasOnly = Settings.builder().put("cluster.routing.rebalance.enable", "replicas").build()
    withAspenCluster(3, settings = replicasOnly): cluster =>
      cluster.stopNode(2)
      create(cluster, "aspen", aspenIndex(2, "index.number_of_replicas" -> "1"))
      indexDocs(cluster, "aspen", 0 until 20)
      shardsOf(cluster, "aspen").map(nodeOf(cluster, _)).toSet shouldBe Set(0, 1)
      // Four copies on two nodes: the balancer gives the new node one of the replicas
      cluster.startNode(2)
      eventually(60.seconds)(shardsOf(cluster, "aspen").exists(s => s.started && nodeOf(cluster, s) == 2))
        .shouldBe(true)
      settled(cluster, "aspen")
      val moved = shardsOf(cluster, "aspen").filter(s => nodeOf(cluster, s) == 2)
      moved should have size 1
      val copy = moved.head
      copy.primary shouldBe false
      copy.role shouldBe ShardRouting.Role.SEARCH_ONLY
      val r = recoveries(cluster, "aspen").filter(r => r.getShardId.id == copy.id && r.getPrimary == copy.primary
        && r.getTargetNode.getId == cluster.nodeId(2))
      r should have size 1
      withClue(s"${r.head.getShardId} on ${cluster.nodeName(2)}: "):
        r.head.getStage shouldBe RecoveryState.Stage.DONE
        r.head.getIndex.recoveredBytes shouldBe 0
        r.head.getIndex.recoveredFileCount shouldBe 0
      val onMoved = cluster.client(cluster.master).prepareSearch("aspen")
        .setPreference(s"_shards:${copy.id}|_only_nodes:${cluster.nodeId(2)}").setSize(0).setTrackTotalHits(true).get()
      onMoved.getHits.getTotalHits.value() should be > 0L
      onMoved.getTotalShards shouldBe 1
      val total = cluster.client(cluster.master).prepareSearch("aspen").setSize(0).setTrackTotalHits(true).get()
      total.getHits.getTotalHits.value() shouldBe 20

  atest("Review Focus 4: a search-idle replica shows documents indexed meanwhile on its next search"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(1, "index.search.idle.after" -> "1s"))
      val node = replicaNodes(cluster, "aspen").head
      foundOn(cluster, node, "aspen", "a") shouldBe 0
      // Every copy goes search-idle: nothing searches either for over a second. The replica's scheduled refreshes
      // (polls) are skipped from then on, so only its next search makes it poll. Searches go to the replica only, so
      // the primary is search-idle too: it must still refresh on schedule, publishing, or no replica could ever show
      // the document
      val primary = primaryNode(cluster, "aspen")
      eventually(30.seconds)(shardOn(cluster, node, "aspen").isSearchIdle
        && shardOn(cluster, primary, "aspen").isSearchIdle) shouldBe true
      put(cluster, "aspen", "a")
      // Until the primary's scheduled refresh (the default interval, 5 s) has shown it, so published it: read from its
      // engine, which neither counts as a search nor refreshes. The replica, idle, has not polled since
      eventually(30.seconds)(shownByEngine(cluster, primary, "aspen", "a")) shouldBe true
      shardOn(cluster, node, "aspen").isSearchIdle shouldBe true
      foundOn(cluster, node, "aspen", "a") shouldBe 1

  /** Settings of the announcement tests: a 1 s refresh interval, and a fallback poll so far off that within a test
    * only an announcement (or a search) can make the replica poll
    */
  private val pushed = Seq("index.refresh_interval" -> "1s", "index.aspen.replica_fallback_poll_interval" -> "1h")

  /** Counts the Aspen polls of node `node`'s replica of `index` from now on */
  private def countPolls(cluster: TestCluster, node: Int, index: String): java.util.concurrent.atomic.AtomicInteger =
    val polls = new java.util.concurrent.atomic.AtomicInteger()
    searchEngineOn(cluster, node, index).beforeAspenRefresh = () => polls.incrementAndGet(): Unit
    polls

  atest("a replica shows a new document pushed by the primary, polling only on the push"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", aspen(1, pushed*))
      val replica = replicaNodes(cluster, "aspen").head
      val polls = countPolls(cluster, replica, "aspen")
      put(cluster, "aspen", "a")
      // No explicit refresh, and no fallback poll within the test: only the primary's announcement of its scheduled
      // refresh's point can have made the replica poll
      eventually(10.seconds)(foundOn(cluster, replica, "aspen", "a") == 1) shouldBe true
      polls.get should be > 0

  atest("a replica of an index with no writes does not poll Aspen"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", aspen(1, pushed*))
      settled(cluster, "aspen")
      val replica = replicaNodes(cluster, "aspen").head
      val polls = countPolls(cluster, replica, "aspen")
      // Five scheduled refreshes of the replica, each skipped: nothing announced, and the fallback is an hour off
      Thread.sleep(5000)
      polls.get shouldBe 0

  atest("a search-idle replica does not poll on a push, and its next search finds the document"):
    withAspenCluster(2): cluster =>
      // The default refresh interval (5 s), not an explicit one: Elasticsearch skips a search-idle shard's scheduled
      // refresh only when its interval is not set explicitly (`IndexSettings.isExplicitRefresh`)
      create(cluster, "aspen", aspen(1, "index.aspen.replica_fallback_poll_interval" -> "1h",
        "index.search.idle.after" -> "1s"))
      val replica = replicaNodes(cluster, "aspen").head
      val primary = primaryNode(cluster, "aspen")
      val polls = countPolls(cluster, replica, "aspen")
      // The replica's own scheduled refresh would also record the pending refresh within 5 s, so this test does not
      // show the handler records it at once: "Review Focus 4" does, its search coming right after the publish
      eventually(30.seconds)(shardOn(cluster, replica, "aspen").isSearchIdle) shouldBe true
      polls.set(0)
      put(cluster, "aspen", "a")
      // Published (read from the primary's engine, which neither counts as a search nor refreshes), so announced;
      // the idle replica records a pending refresh rather than polling
      eventually(30.seconds)(shownByEngine(cluster, primary, "aspen", "a")) shouldBe true
      Thread.sleep(2000)
      polls.get shouldBe 0
      foundOn(cluster, replica, "aspen", "a") shouldBe 1

  atest("a search-idle replica with an explicit refresh interval shows a push that came during a poll in flight"):
    withAspenCluster(2): cluster =>
      // An explicit interval (-1: no scheduled refresh on either copy) makes Elasticsearch's scheduled refresh of the
      // idle replica take the non-blocking maybeRefresh, which skips behind a poll in flight. That poll read Aspen
      // before the push's publish, and nothing else would poll: the handler must queue a blocking refresh
      // Its own name: `dropped` is shared by every cluster of the test run
      val index = "aspen-idle-explicit"
      create(cluster, index, aspen(1, "index.refresh_interval" -> "-1",
        "index.aspen.replica_fallback_poll_interval" -> "1h", "index.search.idle.after" -> "1s"))
      settled(cluster, index)
      val replica = replicaNodes(cluster, index).head
      val engine = searchEngineOn(cluster, replica, index)
      eventually(30.seconds)(shardOn(cluster, replica, index).isSearchIdle) shouldBe true
      def flush(): Unit = cluster.client(cluster.master).admin().indices().prepareFlush(index).get(timeout): Unit
      // A point the replica is not told of, which the poll in flight below reads and is held showing
      TransportAspenPublishedAction.dropped.add(index)
      try
        put(cluster, index, "a")
        flush()
      finally TransportAspenPublishedAction.dropped.remove(index)
      val inFlight = new java.util.concurrent.CountDownLatch(1)
      val release = new java.util.concurrent.CountDownLatch(1)
      engine.beforeWrap = () =>
        inFlight.countDown()
        release.await(): Unit
      val poll = new org.elasticsearch.action.support.PlainActionFuture[Engine.RefreshResult]()
      val poller = new Thread(() => engine.maybeRefresh("test", poll))
      poller.start()
      try
        inFlight.await(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
        engine.beforeWrap = () => ()
        // Published by the flush's internal refresh, so announced; the replica's poll is in flight, past its read
        put(cluster, index, "b")
        flush()
        eventually(30.seconds)(engine.announcementUnshown) shouldBe true
        // Lets the handler, which recorded it, run its scheduled refresh while the poll is still in flight
        Thread.sleep(500)
      finally release.countDown()
      poll.actionGet(timeout)
      eventually(10.seconds)(shownByEngine(cluster, replica, index, "b")) shouldBe true
      shownByEngine(cluster, replica, index, "a") shouldBe true

  atest("a burst of wait_for writes, each announced, completes and the replica finds every document"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", aspen(1, pushed*))
      val replica = replicaNodes(cluster, "aspen").head
      // Concurrent, so publishes come while announcements are in flight: the announcer coalesces them
      val writes = (0 until 20).map: i =>
        cluster.client(cluster.master).prepareIndex("aspen").setId(s"d$i").setSource("body", s"hello $i")
          .setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL).execute()
      writes.foreach(_.actionGet(timeout))
      countOn(cluster, replica, "aspen") shouldBe 20

  atest("with announcements dropped, a replica catches up at its fallback poll"):
    withAspenCluster(2): cluster =>
      // Its own name: `dropped` is shared by every cluster of the test run
      val index = "aspen-dropped"
      TransportAspenPublishedAction.dropped.add(index)
      try
        create(cluster, index, aspen(1, "index.refresh_interval" -> "1s",
          "index.aspen.replica_fallback_poll_interval" -> "2s"))
        val replica = replicaNodes(cluster, index).head
        put(cluster, index, "a")
        eventually(15.seconds)(foundOn(cluster, replica, index, "a") == 1) shouldBe true
      finally TransportAspenPublishedAction.dropped.remove(index)

  /** `index`'s primary node, once its copy is search-idle */
  private def idlePrimary(cluster: TestCluster, index: String): Int =
    val primary = primaryNode(cluster, index)
    eventually(30.seconds)(shardOn(cluster, primary, index).isSearchIdle) shouldBe true
    primary

  /** Writes `id` to a search-idle primary and checks that more than a refresh interval later (the shard's own, so at
    * least one scheduled refresh has come) its engine still does not show it: its scheduled refreshes were skipped, so
    * nothing was published
    */
  private def putHeldBack(cluster: TestCluster, index: String, primary: Int, id: String): Assertion =
    put(cluster, index, id)
    val interval = shardOn(cluster, primary, index).indexSettings.getRefreshInterval
    interval.millis should be > 0L
    Thread.sleep(interval.millis + 1000)
    shownByEngine(cluster, primary, index, id) shouldBe false
    shardOn(cluster, primary, index).hasRefreshPending shouldBe true

  atest("a search-idle primary without replicas skips scheduled refreshes; its next search shows the writes"):
    withAspenCluster(1): cluster =>
      create(cluster, "aspen", aspen(0, "index.search.idle.after" -> "1s"))
      // Aspen indices refresh every 5 s by default, a default and not an explicit setting: an explicit interval would
      // stop the primary from skipping refreshes while search-idle (IndexSettings.isExplicitRefresh)
      val settings = cluster.client().admin().indices()
        .getSettings(new GetSettingsRequest(timeout).indices("aspen").includeDefaults(true)).get()
      settings.getIndexToSettings.get("aspen").get("index.refresh_interval") shouldBe null
      settings.getSetting("aspen", "index.refresh_interval") shouldBe "5s"
      val primary = idlePrimary(cluster, "aspen")
      val indexSettings = shardOn(cluster, primary, "aspen").indexSettings
      indexSettings.getRefreshInterval shouldBe TestCluster.timeValue(5.seconds)
      indexSettings.isExplicitRefresh shouldBe false
      putHeldBack(cluster, "aspen", primary, "a")
      foundOn(cluster, primary, "aspen", "a") shouldBe 1

  atest("a replica added to a search-idle primary shows the writes made while it idled"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(0, "index.search.idle.after" -> "1s"))
      val primary = idlePrimary(cluster, "aspen")
      putHeldBack(cluster, "aspen", primary, "a")
      setReplicas(cluster, "aspen", 1)
      val replica = replicaNodes(cluster, "aspen").head
      // No explicit refresh: the primary, now with a search copy, publishes at its next scheduled refresh (5 s by
      // default), and the started replica's search polls. A few intervals, not 30 s: a primary that kept idling, or woke
      // late, fails here
      eventually(15.seconds)(foundOn(cluster, replica, "aspen", "a") == 1) shouldBe true

  atest("an unassigned search replica does not keep a primary from going search-idle"):
    withAspenCluster(1): cluster =>
      create(cluster, "aspen", aspen(0, "index.search.idle.after" -> "1s"))
      // One node: the search replica can never be placed beside its primary, so it stays unassigned (no green wait)
      cluster.client().admin().indices().prepareUpdateSettings("aspen")
        .setSettings(Settings.builder().put("index.number_of_replicas", 1)).get()
      val replicas = shardsOf(cluster, "aspen").filterNot(_.primary)
      replicas.map(r => (r.role, r.unassigned)) shouldBe Seq((ShardRouting.Role.SEARCH_ONLY, true))
      val primary = idlePrimary(cluster, "aspen")
      putHeldBack(cluster, "aspen", primary, "u")
      foundOn(cluster, primary, "aspen", "u") shouldBe 1

  atest("removing the replicas lets the primary idle again"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(1, "index.search.idle.after" -> "1s"))
      setReplicas(cluster, "aspen", 0)
      settled(cluster, "aspen")
      val primary = idlePrimary(cluster, "aspen")
      putHeldBack(cluster, "aspen", primary, "b")

  atest("a wait_for write to a search-idle primary without replicas completes and is found"):
    withAspenCluster(1): cluster =>
      create(cluster, "aspen", aspen(0, "index.search.idle.after" -> "1s"))
      val primary = idlePrimary(cluster, "aspen")
      put(cluster, "aspen", "c", WriteRequest.RefreshPolicy.WAIT_UNTIL)
      shownByEngine(cluster, primary, "aspen", "c") shouldBe true

  atest("a search-idle primary relocated with unshown writes: the target finds them"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", aspen(0, "index.search.idle.after" -> "1s"))
      val primary = idlePrimary(cluster, "aspen")
      putHeldBack(cluster, "aspen", primary, "d")
      val other = cluster.running.find(_ != primary).get
      val request = new ClusterRerouteRequest(timeout, timeout)
        .add(new MoveAllocationCommand("aspen", 0, cluster.nodeName(primary), cluster.nodeName(other)))
      cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE, request).get()
      settled(cluster, "aspen")
      primaryNode(cluster, "aspen") shouldBe other
      foundOn(cluster, other, "aspen", "d") shouldBe 1

  atest("_forcemerge to 1 segment on an Aspen index with replicas fails no shard; the replicas show 1 segment"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(2, "index.refresh_interval" -> "-1"))
      for i <- 0 until 3 do
        put(cluster, "aspen", s"d$i")
        cluster.client().admin().indices().prepareRefresh("aspen").get()
      val replicas = replicaNodes(cluster, "aspen")
      for node <- replicas do
        withClue(s"${cluster.nodeName(node)}: "):
          Using.resource(searchEngineOn(cluster, node, "aspen").acquireSearcher("leaves"))(
            _.getIndexReader.leaves.size) shouldBe 3
      val merged = cluster.client().admin().indices().prepareForceMerge("aspen").setMaxNumSegments(1).get(timeout)
      withClue(s"${merged.getShardFailures.asScala.map(_.reason)}: "):
        merged.getFailedShards shouldBe 0
      cluster.client().admin().indices().prepareRefresh("aspen").get()
      for node <- replicas do
        withClue(s"${cluster.nodeName(node)}: "):
          Using.resource(searchEngineOn(cluster, node, "aspen").acquireSearcher("leaves"))(
            _.getIndexReader.leaves.size) shouldBe 1
          countOn(cluster, node, "aspen") shouldBe 3
      succeed

  atest("replicas can be added to and removed from an Aspen index"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(0))
      indexDocs(cluster, "aspen", 0 until 10)
      def roles = shardsOf(cluster, "aspen").filterNot(_.primary).map(_.role)
      roles shouldBe empty
      setReplicas(cluster, "aspen", 2)
      roles shouldBe Seq.fill(2)(ShardRouting.Role.SEARCH_ONLY)
      for node <- replicaNodes(cluster, "aspen") do
        foundOn(cluster, node, "aspen", "7") shouldBe 1
      setReplicas(cluster, "aspen", 1)
      roles shouldBe Seq(ShardRouting.Role.SEARCH_ONLY)
      cluster.client().admin().indices().prepareGetSettings(timeout, "aspen").get().getIndexToSettings.get("aspen")
        .get("index.number_of_replicas") shouldBe "1"

  atest("a plain index on the same cluster keeps DEFAULT replicas recovered by copying files"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(1))
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0)
        .build())
      indexDocs(cluster, "plain", 0 until 10)
      cluster.client().admin().indices().prepareFlush("plain").get()
      setReplicas(cluster, "plain", 1)
      shardsOf(cluster, "plain").map(_.role) shouldBe Seq.fill(2)(ShardRouting.Role.DEFAULT)
      shardsOf(cluster, "aspen").filterNot(_.primary).map(_.role) shouldBe Seq(ShardRouting.Role.SEARCH_ONLY)
      val replica = recoveries(cluster, "plain").filterNot(_.getPrimary)
      replica should have size 1
      replica.head.getIndex.recoveredFileCount should be > 0
      replica.head.getIndex.recoveredBytes should be > 0L

  atest("auto_expand_replicas is still refused"):
    withAspenCluster(3): cluster =>
      refusal(cluster.client().admin().indices().prepareCreate("a")
        .setSettings(aspen(0, "index.auto_expand_replicas" -> "0-all")).get()) should
        include("index.auto_expand_replicas")
      create(cluster, "aspen", aspen(1))
      refusal(cluster.client().admin().indices().prepareUpdateSettings("aspen")
        .setSettings(Settings.builder().put("index.auto_expand_replicas", "0-1")).get()) should
        include("index.auto_expand_replicas")

  atest("a replica moves by reroute and by an exclusion filter, copying nothing"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(1))
      indexDocs(cluster, "aspen", 0 until 20)
      val primary = primaryNode(cluster, "aspen")
      val first = replicaNodes(cluster, "aspen").head
      val other = cluster.running.find(n => n != primary && n != first).get
      val request = new ClusterRerouteRequest(timeout, timeout)
        .add(new MoveAllocationCommand("aspen", 0, cluster.nodeName(first), cluster.nodeName(other)))
      cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE, request).get()
      settled(cluster, "aspen")
      replicaNodes(cluster, "aspen") shouldBe Seq(other)
      primaryNode(cluster, "aspen") shouldBe primary
      shardsOf(cluster, "aspen").filterNot(_.primary).map(_.role) shouldBe Seq(ShardRouting.Role.SEARCH_ONLY)
      recoveredCopyingNothing(cluster, "aspen", other)
      countOn(cluster, other, "aspen") shouldBe 20
      put(cluster, "aspen", "moved", WriteRequest.RefreshPolicy.IMMEDIATE)
      foundOn(cluster, other, "aspen", "moved") shouldBe 1
      // Excluding the replica's node moves it back: the only node left that holds no copy
      cluster.client(cluster.master).admin().indices().prepareUpdateSettings("aspen")
        .setSettings(Settings.builder().put("index.routing.allocation.exclude._name", cluster.nodeName(other))).get()
      settled(cluster, "aspen")
      replicaNodes(cluster, "aspen") shouldBe Seq(first)
      primaryNode(cluster, "aspen") shouldBe primary
      recoveredCopyingNothing(cluster, "aspen", first)
      countOn(cluster, first, "aspen") shouldBe 21
      put(cluster, "aspen", "back", WriteRequest.RefreshPolicy.IMMEDIATE)
      foundOn(cluster, first, "aspen", "back") shouldBe 1
      // No directory is left open for the moved replica on the node it left
      val name = AspenDirectoryFactory.indexName(cluster.indexUUID("aspen"), 0)
      eventually(10.seconds)(TestAspenSystems.openDirectories(cluster.systemId.get, cluster.nodeName(other))
        .forall(_.aspenDirectory.index.name != name)) shouldBe true

  atest("a replica's node lost: the replica is reallocated and searches on it work"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(1))
      indexDocs(cluster, "aspen", 0 until 20)
      val primary = primaryNode(cluster, "aspen")
      val lost = replicaNodes(cluster, "aspen").head
      val term = cluster.state().metadata.getProject(ProjectId.DEFAULT).index("aspen").primaryTerm(0)
      cluster.crashNode(lost)
      cluster.waitForGreen("aspen", 30.seconds)
      settled(cluster, "aspen")
      val replica = replicaNodes(cluster, "aspen")
      replica should have size 1
      replica.head should not be lost
      primaryNode(cluster, "aspen") shouldBe primary
      cluster.state().metadata.getProject(ProjectId.DEFAULT).index("aspen").primaryTerm(0) shouldBe term
      recoveredCopyingNothing(cluster, "aspen", replica.head)
      countOn(cluster, replica.head, "aspen") shouldBe 20
      put(cluster, "aspen", "after", WriteRequest.RefreshPolicy.IMMEDIATE)
      foundOn(cluster, replica.head, "aspen", "after") shouldBe 1

  atest("the primary's node lost: a new primary at a higher term, replicas reallocated, no document lost; Review " +
    "Focus 3: an explicit refresh then reaches the replicas"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(1))
      indexDocs(cluster, "aspen", 0 until 50)
      val lost = primaryNode(cluster, "aspen")
      val term = cluster.state().metadata.getProject(ProjectId.DEFAULT).index("aspen").primaryTerm(0)
      cluster.crashNode(lost)
      cluster.waitForGreen("aspen", 30.seconds)
      settled(cluster, "aspen")
      val primary = primaryNode(cluster, "aspen")
      primary should not be lost
      cluster.state().metadata.getProject(ProjectId.DEFAULT).index("aspen").primaryTerm(0) should be > term
      val replica = replicaNodes(cluster, "aspen")
      replica should have size 1
      replica.head should not be lost
      shardsOf(cluster, "aspen").filterNot(_.primary).map(_.role) shouldBe Seq(ShardRouting.Role.SEARCH_ONLY)
      countOn(cluster, primary, "aspen") shouldBe 50
      countOn(cluster, replica.head, "aspen") shouldBe 50
      // No scheduled refresh from now on: only the explicit refresh can show the new document
      cluster.client(cluster.master).admin().indices().prepareUpdateSettings("aspen")
        .setSettings(Settings.builder().put("index.refresh_interval", "-1")).get()
      put(cluster, "aspen", "new")
      foundOn(cluster, replica.head, "aspen", "new") shouldBe 0
      cluster.client(cluster.master).admin().indices().refresh(new RefreshRequest("aspen")).get()
      foundOn(cluster, replica.head, "aspen", "new") shouldBe 1
      countOn(cluster, replica.head, "aspen") shouldBe 51

  atest("Aspen unreachable for a replica's node: the replica keeps serving what it showed, and catches up"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(1, "index.refresh_interval" -> "1s"))
      put(cluster, "aspen", "a", WriteRequest.RefreshPolicy.IMMEDIATE)
      val node = replicaNodes(cluster, "aspen").head
      val primary = primaryNode(cluster, "aspen")
      foundOn(cluster, node, "aspen", "a") shouldBe 1
      val engine = searchEngineOn(cluster, node, "aspen")
      val failed = new java.util.concurrent.atomic.AtomicInteger()
      engine.beforeAspenRefresh = () =>
        failed.incrementAndGet()
        throw new IOException("simulated: Aspen unreachable from this node")
      try
        put(cluster, "aspen", "b")
        // The primary shows b on its next scheduled refresh; the replica's polls fail meanwhile
        eventually(10.seconds)(foundOn(cluster, primary, "aspen", "b") == 1) shouldBe true
        eventually(10.seconds)(failed.get >= 2) shouldBe true
        foundOn(cluster, node, "aspen", "a") shouldBe 1
        foundOn(cluster, node, "aspen", "b") shouldBe 0
        shardsOf(cluster, "aspen").foreach(s => assert(s.started, s"$s"))
      finally engine.beforeAspenRefresh = () => ()
      eventually(10.seconds)(foundOn(cluster, node, "aspen", "b") == 1) shouldBe true
      searchEngineOn(cluster, node, "aspen") should be theSameInstanceAs engine

  atest("Aspen unreachable at a replica's open on one node: its allocation is retried and it searches"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(1))
      indexDocs(cluster, "aspen", 0 until 10)
      val held = shardsOf(cluster, "aspen").map(nodeOf(cluster, _)).toSet
      val node = cluster.running.find(n => !held.contains(n)).get
      val failed = watchFailedAllocations(cluster, "aspen")
      TestAspenSystems.failOpensOn(cluster.systemId.get, cluster.nodeName(node), 2)
      setReplicas(cluster, "aspen", 2)
      replicaNodes(cluster, "aspen") should contain(node)
      failed.asScala.toSeq should not be empty
      countOn(cluster, node, "aspen") shouldBe 10

  atest("Review Focus 1: closing and reopening an Aspen index with replicas goes green and the replicas search"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(2))
      indexDocs(cluster, "aspen", 0 until 30)
      cluster.client(cluster.master).admin().indices().prepareClose("aspen").get().isAcknowledged shouldBe true
      cluster.waitForGreen("aspen")
      // The closed replicas' NoOpEngines asked for write.lock: their shard directories answered it, Aspen never saw it
      val name = AspenDirectoryFactory.indexName(cluster.indexUUID("aspen"), 0)
      def replicaDirectories() = replicaNodes(cluster, "aspen").map: node =>
        TestAspenSystems.openDirectories(cluster.systemId.get, cluster.nodeName(node))
          .filter(_.aspenDirectory.index.name == name).map(d => (d.obtainedWriteLock, d.aspenDirectory.lockToken))
      replicaDirectories() shouldBe Seq.fill(2)(Seq((false, 0L)))
      cluster.client(cluster.master).admin().indices().prepareOpen("aspen").get().isAcknowledged shouldBe true
      cluster.waitForGreen("aspen", 30.seconds)
      shardsOf(cluster, "aspen").filterNot(_.primary).map(_.role) shouldBe Seq.fill(2)(ShardRouting.Role.SEARCH_ONLY)
      val replicas = replicaNodes(cluster, "aspen")
      replicas should have size 2
      for node <- replicas do countOn(cluster, node, "aspen") shouldBe 30
      put(cluster, "aspen", "reopened", WriteRequest.RefreshPolicy.IMMEDIATE)
      for node <- replicas do foundOn(cluster, node, "aspen", "reopened") shouldBe 1
      replicaDirectories() shouldBe Seq.fill(2)(Seq((false, 0L)))

  atest("Review Focus 2: deleting an Aspen index with replicas leaves no Aspen index"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(2))
      indexDocs(cluster, "aspen", 0 until 20)
      val name = AspenDirectoryFactory.indexName(cluster.indexUUID("aspen"), 0)
      aspenIndexExists(name) shouldBe true
      cluster.client(cluster.master).admin().indices().prepareDelete("aspen").get().isAcknowledged shouldBe true
      eventually(30.seconds)(!aspenIndexExists(name) &&
        AspenDeletions.get(cluster.state().metadata.getProject(ProjectId.DEFAULT)).pending.isEmpty) shouldBe true
      for node <- cluster.running do
        eventually(10.seconds)(TestAspenSystems.openDirectories(cluster.systemId.get, cluster.nodeName(node))
          .forall(_.aspenDirectory.index.name != name)) shouldBe true
      succeed

  atest("Review Focus 5: a snapshot restored with number_of_replicas 1 gets a SEARCH_ONLY replica that searches"):
    withAspenCluster(3): cluster =>
      val admin = cluster.client(cluster.master).admin().cluster()
      admin.preparePutRepository(timeout, timeout, "repo").setType("fs")
        .setSettings(Settings.builder().put("location", cluster.repoPath.resolve("aspen").toString)).get()
        .isAcknowledged shouldBe true
      create(cluster, "source", aspen(0))
      indexDocs(cluster, "source", 0 until 25)
      val info = admin.prepareCreateSnapshot(timeout, "repo", "snap").setIndices("source").setWaitForCompletion(true)
        .get().getSnapshotInfo
      info.failedShards shouldBe 0
      admin.prepareRestoreSnapshot(timeout, "repo", "snap").setWaitForCompletion(true)
        .setRenamePattern("source").setRenameReplacement("copy")
        .setIndexSettings(Settings.builder().put("index.number_of_replicas", 1)).get()
        .getRestoreInfo.failedShards shouldBe 0
      cluster.waitForGreen("copy", 30.seconds)
      shardsOf(cluster, "copy").filter(_.primary).map(_.role) shouldBe Seq(ShardRouting.Role.DEFAULT)
      shardsOf(cluster, "copy").filterNot(_.primary).map(_.role) shouldBe Seq(ShardRouting.Role.SEARCH_ONLY)
      val replica = replicaNodes(cluster, "copy").head
      recoveredCopyingNothing(cluster, "copy", replica)
      countOn(cluster, replica, "copy") shouldBe 25
      put(cluster, "copy", "restored", WriteRequest.RefreshPolicy.IMMEDIATE)
      foundOn(cluster, replica, "copy", "restored") shouldBe 1
