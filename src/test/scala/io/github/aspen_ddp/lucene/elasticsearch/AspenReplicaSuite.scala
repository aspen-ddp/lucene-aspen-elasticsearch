package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.admin.indices.refresh.RefreshRequest
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.action.termvectors.TermVectorsRequest
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.indices.recovery.RecoveryState

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** Copy-free search replicas of Aspen indices on a cluster of in-process nodes: their roles, their recovery (an open,
  * copying nothing), what they show and when, replica count changes, and that a plain index keeps Elasticsearch's own
  * replicas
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

  /** Each copy's recovery state of `index`, by whether it is the primary */
  private def recoveries(cluster: TestCluster, index: String): Seq[RecoveryState] =
    cluster.client().admin().indices().prepareRecoveries(index).get().shardRecoveryInfos().get(index).asScala.toSeq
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

  atest("without an explicit refresh, a replica shows new documents within 3 refresh intervals"):
    withAspenCluster(3): cluster =>
      // A replica shows a document after the primary's scheduled refresh published it and its own then polled: two
      // intervals at most, and the third is slack for a loaded machine (with 1 s intervals, a whole test run's load
      // stretched it to 3.9 s)
      val interval = 2.seconds
      create(cluster, "aspen", aspen(2, "index.refresh_interval" -> s"${interval.toSeconds}s"))
      val replicas = replicaNodes(cluster, "aspen")
      put(cluster, "aspen", "a")
      val start = System.nanoTime()
      for node <- replicas do
        withClue(s"${cluster.nodeName(node)}: "):
          val left = (interval * 3 - (System.nanoTime() - start).nanos).max(Duration.Zero)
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

  atest("Review Focus 4: a search-idle replica shows documents indexed meanwhile on its next search"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", aspen(1, "index.search.idle.after" -> "1s"))
      val node = replicaNodes(cluster, "aspen").head
      foundOn(cluster, node, "aspen", "a") shouldBe 0
      // Every copy goes search-idle: nothing searches either for well over a second. The replica's scheduled refreshes
      // (polls) are skipped from then on, so only its next search makes it poll. Searches go to the replica only, so
      // the primary is search-idle too: it must still refresh on schedule, publishing, or no replica could ever show
      // the document
      Thread.sleep(2500)
      put(cluster, "aspen", "a")
      // Past the primary's scheduled refresh (the default interval, 1 s); the replica, idle, has not polled since
      Thread.sleep(2500)
      foundOn(cluster, node, "aspen", "a") shouldBe 1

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
