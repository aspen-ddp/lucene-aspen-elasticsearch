package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*

import scala.concurrent.duration.*

/** Closing an Aspen index makes each shard's engine a `NoOpEngine`, which takes `write.lock` on a new directory (at the
  * shard's term, set by the directory factory) and trims the translog through the provider. The index opens again with
  * every document, after a crash of a holder of the closed shards too
  */
class AspenCloseSuite extends AspenElasticsearchSuite:
  private val Shards = 2

  private def close(cluster: TestCluster, index: String): Unit =
    cluster.client(cluster.master).admin().indices().prepareClose(index).get().isAcknowledged shouldBe true
    cluster.waitForGreen(index)

  private def open(cluster: TestCluster, index: String): Unit =
    cluster.client(cluster.master).admin().indices().prepareOpen(index).get().isAcknowledged shouldBe true
    cluster.waitForGreen(index, 30.seconds)

  atest("a closed Aspen index opens again with every document, and takes writes"):
    withAspenCluster(2): cluster =>
      create(cluster, "closed", aspenIndex(Shards))
      indexDocs(cluster, "closed", 0 until 100)
      close(cluster, "closed")
      open(cluster, "closed")
      count(cluster, "closed") shouldBe 100
      indexDocs(cluster, "closed", 100 until 110)
      count(cluster, "closed") shouldBe 110

  atest("a closed Aspen index whose holder crashed opens again with every document, and takes writes"):
    withAspenCluster(3): cluster =>
      create(cluster, "crashed", aspenIndex(Shards))
      indexDocs(cluster, "crashed", 0 until 100)
      close(cluster, "crashed")
      cluster.crashNode(victim(cluster, "crashed", Shards))
      cluster.waitForGreen("crashed", 30.seconds)
      open(cluster, "crashed")
      count(cluster, "crashed") shouldBe 100
      indexDocs(cluster, "crashed", 100 until 110)
      count(cluster, "crashed") shouldBe 110
