package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A node holding Aspen primaries crashes and does not come back at once: the `aspen` allocator declines the lost
  * primaries, so the balancer places them on the other nodes immediately, where they reopen the same Aspen indexes
  * with every acknowledged document. The crashed node, when it rejoins, gets no second primary
  */
class AspenLostPrimarySuite extends AspenElasticsearchSuite:
  private val Shards = 3

  atest("a crashed node's primaries are placed on the others within 30 s with every document, and take writes"):
    withAspenCluster(3): cluster =>
      create(cluster, "lost", aspenIndex(Shards))
      indexDocs(cluster, "lost", 0 until 100)
      val failed = watchFailedAllocations(cluster, "lost")
      val node = victim(cluster, "lost", Shards)
      cluster.crashNode(node)
      cluster.waitForGreen("lost", 30.seconds)
      (0 until Shards).foreach(s => cluster.nodeOf("lost", s) should not be node)
      count(cluster, "lost") shouldBe 100
      indexDocs(cluster, "lost", 100 until 101)
      count(cluster, "lost") shouldBe 101
      failed.asScala.toSeq shouldBe empty

  atest("the crashed node rejoins without a second primary, and the documents are intact"):
    withAspenCluster(3): cluster =>
      create(cluster, "rejoin", aspenIndex(Shards))
      indexDocs(cluster, "rejoin", 0 until 100)
      val node = victim(cluster, "rejoin", Shards)
      cluster.crashNode(node)
      cluster.waitForGreen("rejoin", 30.seconds)
      cluster.startNode(node)
      cluster.waitForGreen("rejoin")
      val shards = shardsOf(cluster, "rejoin")
      shards.count(_.primary) shouldBe Shards
      shards.size shouldBe Shards
      shards.foreach(s => assert(s.started, s"$s"))
      count(cluster, "rejoin") shouldBe 100
      indexDocs(cluster, "rejoin", 100 until 101)
      count(cluster, "rejoin") shouldBe 101
