package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A node holding Aspen shards stops, cleanly or as a crash, and starts again: its shards are placed again at once
  * (on it or, as `index.unassigned.node_left.delayed_timeout` is 0, on another node), at a raised primary term, so
  * each takes `write.lock` without waiting for an earlier holder's lease, and no allocation fails. Three nodes, so the
  * cluster keeps a master while one is down; the node stopped holds a shard and is not the master
  */
class AspenRestartSuite extends AspenElasticsearchSuite:
  private val Shards = 3

  private def restart(crash: Boolean): scala.concurrent.Future[org.scalatest.Assertion] =
    withAspenCluster(3): cluster =>
      create(cluster, "restart", aspenIndex(Shards))
      indexDocs(cluster, "restart", 0 until 100)
      val failed = watchFailedAllocations(cluster, "restart")
      val node = victim(cluster, "restart", Shards)
      val others = cluster.running.filter(_ != node)
      val before = cluster.running.map(i => i -> lockWaits(cluster, i)).toMap
      if crash then cluster.crashNode(node) else cluster.stopNode(node)
      cluster.startNode(node)
      cluster.waitForGreen("restart")
      count(cluster, "restart") shouldBe 100
      indexDocs(cluster, "restart", 100 until 110)
      count(cluster, "restart") shouldBe 110
      // Every write.lock taken since (by the restarted node, or by the others for the shards they took over) was taken
      // at once: a wait for the earlier holder's lease would be a second or more
      val waits = cluster.running.flatMap: i =>
        TestAspenSystems.writeLockWaits(cluster.systemId.get, cluster.nodeName(i)).drop(before.getOrElse(i, 0))
      waits should not be empty
      waits.foreach(w => assert(w < 1.second, s"a write.lock wait of $w"))
      failed.asScala.toSeq shouldBe empty
      others should not be empty

  atest("a node stopped cleanly and started again: green, every document, no failed allocation, no lock wait"):
    restart(crash = false)

  atest("a node crashed and started again: green, every document, no failed allocation, no lock wait"):
    restart(crash = true)
