package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import org.elasticsearch.action.admin.cluster.reroute.{ClusterRerouteRequest, TransportClusterRerouteAction}
import org.elasticsearch.cluster.health.ClusterHealthStatus
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand
import org.elasticsearch.common.Priority
import org.elasticsearch.common.settings.Settings

import scala.concurrent.duration.*

/** Started primaries of Aspen indices are never moved until copy-free primary relocation (stage 3): the `aspen` move
  * decider refuses allocating a started primary elsewhere and rebalancing it, so an exclusion filter, a reroute `move`
  * and the balancer leave it where it is, and the balancer is not stuck on it. Replicas move (`AspenReplicaSuite`)
  */
class AspenMoveSuite extends AspenElasticsearchSuite:
  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private def placement(cluster: TestCluster, index: String, shards: Int): Seq[Int] =
    (0 until shards).map(cluster.nodeOf(index, _))

  /** Waits until the master has processed every task queued before this call (the reroute a settings change makes
    * included), then `settle` more for a relocation the balancer would start asynchronously to begin
    */
  private def quiesce(cluster: TestCluster, settle: FiniteDuration): Unit =
    cluster.client(cluster.master).admin().cluster().prepareHealth(timeout).setWaitForEvents(Priority.LANGUID).get()
    Thread.sleep(settle.toMillis)

  atest("excluding the holder's name and a reroute move leave an Aspen shard where it is, with the decider's reason"):
    withAspenCluster(3): cluster =>
      create(cluster, "stay", aspenIndex(1))
      val holder = cluster.nodeOf("stay", 0)
      val target = cluster.running.find(_ != holder).get
      cluster.client(cluster.master).admin().indices().prepareUpdateSettings("stay")
        .setSettings(Settings.builder().put("index.routing.allocation.exclude._name", cluster.nodeName(holder))).get()
      quiesce(cluster, 1.second)
      cluster.nodeOf("stay", 0) shouldBe holder
      shardsOf(cluster, "stay").foreach(s => assert(s.started && !s.relocating, s"$s"))
      val request = new ClusterRerouteRequest(timeout, timeout)
        .add(new MoveAllocationCommand("stay", 0, cluster.nodeName(holder), cluster.nodeName(target)))
      val e = intercept[Exception](cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE, request)
        .get())
      val messages = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")
      messages should include(AspenMoveDecider.Message)
      AspenMoveDecider.Message should startWith("primaries of index.aspen.enabled indices cannot be moved")
      cluster.nodeOf("stay", 0) shouldBe holder
      indexDocs(cluster, "stay", 0 until 5)
      count(cluster, "stay") shouldBe 5

  atest("the balancer leaves Aspen shards crowded on one node, and is not stuck"):
    withAspenCluster(3): cluster =>
      val first = cluster.nodeName(cluster.running.head)
      create(cluster, "crowded", aspenIndex(6, "index.routing.allocation.require._name" -> first))
      cluster.client(cluster.master).admin().indices().prepareUpdateSettings("crowded")
        .setSettings(Settings.builder().putNull("index.routing.allocation.require._name")).get()
      val before = placement(cluster, "crowded", 6)
      before.distinct shouldBe Seq(cluster.running.head)
      quiesce(cluster, 2.seconds)
      placement(cluster, "crowded", 6) shouldBe before
      shardsOf(cluster, "crowded").foreach(s => assert(s.started && !s.relocating, s"$s"))
      val health = cluster.client(cluster.master).admin().cluster().prepareHealth(timeout, "crowded")
        .setWaitForEvents(Priority.LANGUID).setWaitForStatus(ClusterHealthStatus.GREEN).get()
      health.isTimedOut shouldBe false
