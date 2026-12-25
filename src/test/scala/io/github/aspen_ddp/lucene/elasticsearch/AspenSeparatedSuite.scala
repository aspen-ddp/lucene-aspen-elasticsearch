package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, NoSuchIndex}
import org.elasticsearch.action.DocWriteResponse
import org.elasticsearch.action.support.WriteRequest.RefreshPolicy
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.index.shard.IndexShard

import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Try, Using}

/** Separated indices (`index.aspen.primary_searchable: false`) on nodes 0 and 1, which only index, and node 2, which
  * only searches: the primary serves no search and does no search work, and everything else works as on any Aspen index
  */
class AspenSeparatedSuite extends AspenElasticsearchSuite:
  import AspenClusterOps.*

  private val Index = "s"
  private val SearchNode = 2

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private def withSeparated[T](body: TestCluster => T) =
    val copies = Seq("index", "index", "search")
    withAspenCluster(3, nodeSettings = i => Settings.builder().put("aspen.node.copies", copies(i)).build())(body)

  /** A separated index of one shard which no write flushes */
  private def separated(extra: (String, String)*): Settings =
    aspenIndex(1, Seq("index.aspen.primary_searchable" -> "false", "index.translog.flush_threshold_size" -> "1gb") ++
      extra*)

  private def primaryNode(cluster: TestCluster): Int = cluster.nodeOf(Index, 0)

  private def primary(cluster: TestCluster): IndexShard = shardOn(cluster, primaryNode(cluster), Index)

  private def replica(cluster: TestCluster): IndexShard = shardOn(cluster, SearchNode, Index)

  private def queries(shard: IndexShard): Long = shard.searchStats().getTotal.getQueryCount

  private def put(cluster: TestCluster, id: String, refresh: RefreshPolicy = RefreshPolicy.NONE): Unit =
    cluster.client(cluster.master).prepareIndex(Index).setId(id).setSource("body", s"hello $id", "tag", id)
      .setRefreshPolicy(refresh).get(timeout)

  private def refresh(cluster: TestCluster): Unit =
    cluster.client(cluster.master).admin().indices().prepareRefresh(Index).get(timeout).getFailedShards shouldBe 0

  private def found(cluster: TestCluster, id: String): Long =
    cluster.client(cluster.master).prepareSearch(Index).setQuery(QueryBuilders.idsQuery().addIds(id)).setSize(0)
      .setTrackTotalHits(true).get(timeout).getHits.getTotalHits.value()

  /** The `AspenDirectory` of node `node`'s copy */
  private def directoryOn(cluster: TestCluster, node: Int): AspenDirectory =
    val name = AspenDirectoryFactory.indexName(cluster.indexUUID(Index), 0)
    val dirs = TestAspenSystems.openDirectories(cluster.systemId.get, cluster.nodeName(node)).map(_.aspenDirectory)
      .filter(_.index.name == name)
    dirs should have size 1
    dirs.head

  private def aspenIndexExists(name: String): Boolean =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)) match
      case Failure(_: NoSuchIndex) => false
      case Failure(e) => throw e
      case _ => true

  atest("the primary is INDEX_ONLY, its replica SEARCH_ONLY, and only the replica searches"):
    withSeparated: cluster =>
      create(cluster, Index, separated())
      val (primaries, replicas) = shardsOf(cluster, Index).partition(_.primary)
      primaries.map(_.role) shouldBe Seq(ShardRouting.Role.INDEX_ONLY)
      replicas.map(_.role) shouldBe Seq(ShardRouting.Role.SEARCH_ONLY)
      indexDocs(cluster, Index, 0 until 5)
      for _ <- 0 until 10 do count(cluster, Index) shouldBe 5
      queries(primary(cluster)) shouldBe 0
      queries(replica(cluster)) should be >= 10L

  atest("Review Focus 4: a search through an ingest node with preference _local is served by the replica"):
    withSeparated: cluster =>
      create(cluster, Index, separated())
      indexDocs(cluster, Index, 0 until 5)
      for node <- cluster.running do
        withClue(s"${cluster.nodeName(node)}: "):
          cluster.client(node).prepareSearch(Index).setPreference("_local").setSize(0).setTrackTotalHits(true)
            .get(timeout).getHits.getTotalHits.value() shouldBe 5
      queries(primary(cluster)) shouldBe 0

  atest("refresh=wait_for and refresh=true complete without a flush, and the replica finds the document"):
    withSeparated: cluster =>
      create(cluster, Index, separated("index.refresh_interval" -> "1s"))
      val flushes = primary(cluster).flushStats().getTotal
      for (id, policy) <- Seq("waited" -> RefreshPolicy.WAIT_UNTIL, "forced" -> RefreshPolicy.IMMEDIATE) do
        withClue(s"$id: "):
          put(cluster, id, policy)
          found(cluster, id) shouldBe 1
      primary(cluster).flushStats().getTotal shouldBe flushes

  atest("realtime get, multi-get, term vectors and _update see an unrefreshed document"):
    withSeparated: cluster =>
      create(cluster, Index, separated("index.refresh_interval" -> "-1"))
      val client = cluster.client(cluster.master)
      def unrefreshed(id: String): Unit =
        put(cluster, id)
        found(cluster, id) shouldBe 0
      unrefreshed("get")
      client.prepareGet(Index, "get").setRealtime(true).get(timeout).isExists shouldBe true
      unrefreshed("mget")
      val mget = client.prepareMultiGet().add(Index, "mget").setRealtime(true).get(timeout).getResponses()(0)
      mget.getFailure shouldBe null
      mget.getResponse.isExists shouldBe true
      unrefreshed("update")
      client.prepareUpdate(Index, "update").setDoc("tag", "changed").get(timeout).getResult shouldBe
        DocWriteResponse.Result.UPDATED
      client.prepareGet(Index, "update").get(timeout).getSourceAsMap.get("tag") shouldBe "changed"
      unrefreshed("tv")
      client.prepareTermVectors(Index, "tv").setRealtime(true).get(timeout).isExists shouldBe true

  atest("no warming runs on the primary"):
    withSeparated: cluster =>
      cluster.client(cluster.master).admin().indices().prepareCreate(Index).setSettings(separated())
        .setMapping("tag", "type=keyword,eager_global_ordinals=true").get(timeout)
      cluster.waitForGreen(Index)
      for i <- 0 until 3 do
        put(cluster, s"d$i")
        refresh(cluster)
      eventually(TestCluster.Timeout)(replica(cluster).warmerStats().total > 0) shouldBe true
      primary(cluster).warmerStats().total shouldBe 0
      directoryOn(cluster, primaryNode(cluster)).options.prewarm.enabled shouldBe false
      directoryOn(cluster, SearchNode).options.prewarm.enabled shouldBe true

  atest("a primary moves between ingest nodes while a client indexes"):
    withSeparated: cluster =>
      create(cluster, Index, separated())
      val from = primaryNode(cluster)
      val to = 1 - from
      indexing(cluster, Index, SearchNode): indexer =>
        indexer.await(5)
        move(cluster, Index, 0, from, to)
        waitForSettled(cluster, Index, MoveWhileIndexingTimeout)
        primaryNode(cluster) shouldBe to
        indexer.await(5)
        indexer.verify()
      shardsOf(cluster, Index).find(_.primary).map(_.role) shouldBe Some(ShardRouting.Role.INDEX_ONLY)
      directoryOn(cluster, to).options.prewarm.enabled shouldBe false

  atest("_forcemerge, close and reopen, and deletion work"):
    withSeparated: cluster =>
      val indices = cluster.client(cluster.master).admin().indices()
      create(cluster, Index, separated("index.refresh_interval" -> "-1"))
      for i <- 0 until 3 do
        put(cluster, s"d$i")
        refresh(cluster)
      def segments: Int =
        Using.resource(replica(cluster).getEngineOrNull.acquireSearcher("leaves"))(_.getIndexReader.leaves.size)
      segments shouldBe 3
      indices.prepareForceMerge(Index).setMaxNumSegments(1).get(timeout).getFailedShards shouldBe 0
      refresh(cluster)
      segments shouldBe 1
      indices.prepareClose(Index).get(timeout).isAcknowledged shouldBe true
      cluster.waitForGreen(Index)
      indices.prepareOpen(Index).get(timeout).isAcknowledged shouldBe true
      cluster.waitForGreen(Index)
      count(cluster, Index) shouldBe 3
      val name = AspenDirectoryFactory.indexName(cluster.indexUUID(Index), 0)
      aspenIndexExists(name) shouldBe true
      indices.prepareDelete(Index).get(timeout).isAcknowledged shouldBe true
      eventually(30.seconds)(!aspenIndexExists(name) &&
        AspenDeletions.get(cluster.state().metadata.getProject(ProjectId.DEFAULT)).pending.isEmpty) shouldBe true
