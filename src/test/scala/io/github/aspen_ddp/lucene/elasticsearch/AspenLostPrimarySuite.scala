package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import org.elasticsearch.action.admin.cluster.reroute.{ClusterRerouteRequest, TransportClusterRerouteAction}
import org.elasticsearch.cluster.routing.allocation.command.AllocateEmptyPrimaryAllocationCommand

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
      waitForSettled(cluster, "rejoin")
      val shards = shardsOf(cluster, "rejoin")
      shards.count(_.primary) shouldBe Shards
      shards.size shouldBe Shards
      shards.foreach(s => assert(s.started, s"$s"))
      count(cluster, "rejoin") shouldBe 100
      indexDocs(cluster, "rejoin", 100 until 101)
      count(cluster, "rejoin") shouldBe 101

  atest("an empty primary placed while the crashed holder's lease lives takes the index at once, emptied, and writable"):
    // Leases far longer than the test's bound: the crashed holder's is live throughout
    val lease = 20.seconds
    withAspenCluster(3, options = clusterOptions(leaseExpiry = lease)): cluster =>
      val holder = cluster.running.find(_ != cluster.master).get
      val target = cluster.running.find(n => n != holder && n != cluster.master).get
      create(cluster, "empty", aspenIndex(1, "index.routing.allocation.require._name" -> cluster.nodeName(holder)))
      indexDocs(cluster, "empty", 0 until 20)
      cluster.crashNode(holder)
      val crashed = System.nanoTime()
      // The pin keeps the lost primary unassigned; allocate_empty_primary ignores the deciders
      val deadline = 10.seconds.fromNow
      while shardsOf(cluster, "empty").exists(_.assignedToNode) && deadline.hasTimeLeft() do
        Thread.sleep(50)
      val timeout = TestCluster.timeValue(TestCluster.Timeout)
      val request = new ClusterRerouteRequest(timeout, timeout)
        .add(new AllocateEmptyPrimaryAllocationCommand("empty", 0, cluster.nodeName(target), true))
      cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE, request).get()
      cluster.waitForGreen("empty", 30.seconds)
      // Its higher primary term took write.lock without waiting for the live lease
      (System.nanoTime() - crashed).nanos should be < lease / 2
      TestAspenSystems.writeLockWaits(cluster.systemId.get, cluster.nodeName(target)).filter(_ >= 1.second) shouldBe empty
      cluster.nodeOf("empty", 0) shouldBe target
      count(cluster, "empty") shouldBe 0
      indexDocs(cluster, "empty", 0 until 3)
      count(cluster, "empty") shouldBe 3
