package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.UnavailableShardsException
import org.elasticsearch.action.search.SearchPhaseExecutionException
import org.elasticsearch.action.support.ActiveShardCount
import org.elasticsearch.action.support.WriteRequest.RefreshPolicy
import org.elasticsearch.cluster.health.ClusterHealthStatus
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.common.settings.Settings

import java.util.concurrent.atomic.AtomicReferenceArray
import scala.concurrent.duration.*

/** Separated indices when the nodes taking one kind of copy are missing or lost: indexing goes on without search nodes,
  * and nothing acknowledged is lost with an ingest node. Node 0, the master, stays up in each test
  */
class AspenSeparatedFailureSuite extends AspenElasticsearchSuite:
  import AspenClusterOps.*

  private val Index = "s"

  private def nodes(copies: String*): Int => Settings =
    i => Settings.builder().put("aspen.node.copies", copies(i)).build()

  private def separated(extra: (String, String)*): Settings =
    aspenIndex(1, ("index.aspen.primary_searchable" -> "false") +: extra*)

  /** Creates the index where no search node can hold its replica, and waits for its primary */
  private def createYellow(cluster: TestCluster, settings: Settings): Unit =
    cluster.client(cluster.master).admin().indices().prepareCreate(Index).setSettings(settings)
      .setWaitForActiveShards(ActiveShardCount.NONE).get().isAcknowledged shouldBe true
    cluster.waitForStatus(Index, ClusterHealthStatus.YELLOW)

  private def replicaNode(cluster: TestCluster): Int =
    val replica = shardsOf(cluster, Index).filterNot(_.primary).head
    cluster.running.find(cluster.nodeId(_) == replica.currentNodeId).getOrElse(fail(s"$replica is on no running node"))

  atest("Review Focus 1: with no search node, an index takes writes, wait_for included, and searches fail"):
    val copies = AtomicReferenceArray(Array("index", "index"))
    withAspenCluster(2, nodeSettings = i => nodes(copies.get(0), copies.get(1))(i)): cluster =>
      createYellow(cluster, separated())
      for policy <- Seq(RefreshPolicy.NONE, RefreshPolicy.WAIT_UNTIL, RefreshPolicy.IMMEDIATE) do
        withClue(s"$policy: "):
          cluster.client(cluster.master).prepareIndex(Index).setId(policy.toString).setSource("n", 1)
            .setRefreshPolicy(policy).get(TestCluster.timeValue(30.seconds)).getShardInfo.getFailed shouldBe 0
      intercept[SearchPhaseExecutionException](count(cluster, Index))
      cluster.stopNode(1)
      copies.set(1, "search")
      cluster.startNode(1)
      cluster.waitForGreen(Index)
      count(cluster, Index) shouldBe 3

  atest("an explicit wait_for_active_shards of 1 refuses a write while no replica is active"):
    withAspenCluster(2, nodeSettings = nodes("index", "index")): cluster =>
      createYellow(cluster, separated("index.write.wait_for_active_shards" -> "1"))
      intercept[UnavailableShardsException]:
        cluster.client(cluster.master).prepareIndex(Index).setId("1").setSource("n", 1)
          .setTimeout(TestCluster.timeValue(1.second)).get(TestCluster.timeValue(30.seconds))
      succeed

  atest("losing the search node stops searches, not writes"):
    withAspenCluster(3, nodeSettings = nodes("index", "search", "search")): cluster =>
      create(cluster, Index, separated())
      val lost = replicaNode(cluster)
      indexing(cluster, Index, 0): indexer =>
        indexer.await(5)
        cluster.crashNode(lost)
        indexer.await(5)
        cluster.waitForGreen(Index)
        replicaNode(cluster) shouldBe 3 - lost
        indexer.await(5)
        indexer.verify()
      succeed

  atest("losing the ingest node loses no acknowledged write"):
    withAspenCluster(3, nodeSettings = nodes("search", "index", "index")): cluster =>
      create(cluster, Index, separated())
      val lost = cluster.nodeOf(Index, 0)
      val before = term(cluster, Index)
      indexing(cluster, Index, 0, stopOnFailure = false): indexer =>
        indexer.await(5)
        cluster.crashNode(lost)
        cluster.waitForGreen(Index)
        waitForSettled(cluster, Index)
        cluster.nodeOf(Index, 0) shouldBe 3 - lost
        term(cluster, Index) should be > before
        shardsOf(cluster, Index).find(_.primary).map(_.role) shouldBe Some(ShardRouting.Role.INDEX_ONLY)
        indexer.await(5)
        indexer.verify()
      succeed
