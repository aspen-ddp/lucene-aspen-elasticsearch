package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.admin.cluster.allocation.{ClusterAllocationExplainRequest,
  TransportClusterAllocationExplainAction}
import org.elasticsearch.cluster.health.ClusterHealthStatus
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.common.Strings
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.common.xcontent.ChunkedToXContent

import java.util.concurrent.atomic.AtomicReferenceArray

/** Where a separated index's copies go on a cluster whose nodes set `aspen.node.copies`, and that no other index
  * minds it
  */
class AspenPlacementSuite extends AspenElasticsearchSuite:
  import AspenClusterOps.*

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  /** Node settings giving node `i` the `aspen.node.copies` `copies(i)` */
  private def nodes(copies: String*): Int => Settings =
    i => Settings.builder().put("aspen.node.copies", copies(i)).build()

  private def separated(shards: Int, extra: (String, String)*): Settings =
    aspenIndex(shards, ("index.aspen.primary_searchable" -> "false") +: extra*)

  /** Creates `index` without waiting for any of its shards */
  private def createOnly(cluster: TestCluster, index: String, settings: Settings): Unit =
    cluster.client(cluster.master).admin().indices().prepareCreate(index).setSettings(settings)
      .setWaitForActiveShards(0).get().isAcknowledged shouldBe true

  private def nodeOf(cluster: TestCluster, shard: ShardRouting): Int =
    cluster.running.find(cluster.nodeId(_) == shard.currentNodeId).getOrElse(fail(s"$shard is on no running node"))

  private def primaryNodes(cluster: TestCluster, index: String): Set[Int] =
    shardsOf(cluster, index).filter(_.primary).map(nodeOf(cluster, _)).toSet

  private def replicaNodes(cluster: TestCluster, index: String): Set[Int] =
    shardsOf(cluster, index).filterNot(_.primary).map(nodeOf(cluster, _)).toSet

  /** The allocation explanation, as JSON, of `index`'s primary or replica of shard 0 */
  private def explain(cluster: TestCluster, index: String, primary: Boolean): String =
    val request = new ClusterAllocationExplainRequest(timeout).setIndex(index).setShard(0).setPrimary(primary)
    val response = cluster.client(cluster.master).execute(TransportClusterAllocationExplainAction.TYPE, request).get()
    Strings.toString(ChunkedToXContent.wrapAsToXContent(response.getExplanation))

  atest("primaries go to index nodes and replicas to search nodes"):
    withAspenCluster(4, nodeSettings = nodes("index", "index", "search", "search")): cluster =>
      create(cluster, "s", separated(4))
      waitForSettled(cluster, "s")
      primaryNodes(cluster, "s") shouldBe Set(0, 1)
      replicaNodes(cluster, "s") shouldBe Set(2, 3)

  atest("other indices ignore aspen.node.copies"):
    withAspenCluster(2, nodeSettings = nodes("index", "search")): cluster =>
      create(cluster, "aspen", aspenIndex(4))
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 4)
        .put("index.number_of_replicas", 0).build())
      for index <- Seq("aspen", "plain") do
        waitForSettled(cluster, index)
        withClue(s"$index: "):
          primaryNodes(cluster, index) shouldBe Set(0, 1)
      succeed

  atest("without a search node a replica stays unassigned, explained, until one joins"):
    val copies = AtomicReferenceArray(Array("index", "index"))
    withAspenCluster(2, nodeSettings = i => nodes(copies.get(0), copies.get(1))(i)): cluster =>
      createOnly(cluster, "s", separated(1))
      cluster.waitForStatus("s", ClusterHealthStatus.YELLOW)
      explain(cluster, "s", primary = false) should
        (include(AspenCopiesDecider.Name) and include("aspen.node.copies: index"))
      cluster.stopNode(1)
      copies.set(1, "search")
      cluster.startNode(1)
      cluster.waitForGreen("s")
      primaryNodes(cluster, "s") shouldBe Set(0)
      replicaNodes(cluster, "s") shouldBe Set(1)

  atest("without an index node the primary stays unassigned"):
    withAspenCluster(2, nodeSettings = nodes("search", "search")): cluster =>
      createOnly(cluster, "s", separated(1))
      explain(cluster, "s", primary = true) should
        (include(AspenCopiesDecider.Name) and include("aspen.node.copies: search"))
      shardsOf(cluster, "s").forall(_.unassigned) shouldBe true

  atest("Review Focus 5: a primary is never moved to a search node"):
    withAspenCluster(3, nodeSettings = nodes("index", "search", "search")): cluster =>
      create(cluster, "s", separated(1))
      val free = (Set(1, 2) -- replicaNodes(cluster, "s")).head
      val e = intercept[Exception](move(cluster, "s", 0, from = 0, to = free))
      Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n") should
        include("aspen.node.copies: search")
      waitForSettled(cluster, "s")
      primaryNodes(cluster, "s") shouldBe Set(0)

  atest("a node restarted with another value gives up the copies it may no longer hold"):
    val copies = AtomicReferenceArray(Array("index", "search", "all"))
    withAspenCluster(3, nodeSettings = i => nodes(copies.get(0), copies.get(1), copies.get(2))(i)): cluster =>
      create(cluster, "s", separated(1))
      indexDocs(cluster, "s", 0 until 5)
      cluster.stopNode(0)
      copies.set(0, "search")
      cluster.startNode(0)
      waitForSettled(cluster, "s")
      primaryNodes(cluster, "s") shouldBe Set(2)
      count(cluster, "s") shouldBe 5
