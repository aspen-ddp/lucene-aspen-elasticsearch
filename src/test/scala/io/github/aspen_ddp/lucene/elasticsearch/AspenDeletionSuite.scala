package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, NoSuchIndex}
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.common.Priority
import org.elasticsearch.common.settings.Settings

import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.{Failure, Try}

/** Deleting an Elasticsearch index deletes its shards' Aspen indexes, done by the elected master from cluster state
  * (`AspenIndexCleaner`, `AspenDeletions`): whether or not the shards are assigned or the index is open, across a
  * master failover, and forcibly past a straggler's live lease
  */
class AspenDeletionSuite extends AspenElasticsearchSuite:
  private val Shards = 3

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  /** All shards on node `i`, so stopping or crashing it leaves them unassigned (or their leases live) */
  private def pinnedTo(cluster: TestCluster, i: Int): Settings =
    aspenIndex(Shards, "index.routing.allocation.require._name" -> cluster.nodeName(i))

  /** Deletes `indices` through a running node other than `avoid`, then waits until the master has run every task
    * queued so far (the cleaner's, submitted while the deletion was applied, included)
    */
  private def delete(cluster: TestCluster, indices: Seq[String], avoid: Option[Int] = None): Unit =
    val via = cluster.running.find(i => !avoid.contains(i)).get
    cluster.client(via).admin().indices().prepareDelete(indices*).get().isAcknowledged shouldBe true
    settle(cluster, via)

  private def settle(cluster: TestCluster, via: Int): Unit =
    cluster.client(via).admin().cluster().prepareHealth(timeout).setWaitForEvents(Priority.LANGUID).get()

  /** Runs `body` while a directory on shard 0's Aspen index of `uuid` renews its lease, as a node that has not noticed
    * a deletion would: the index's entry stays pending until `body` returns, or until the cleaner forces the delete
    * (leaseExpiry + ForceMargin after the master first saw it); then it stops renewing and closes
    */
  private def withStraggler[T](uuid: String)(body: => T): T =
    val index = Await.result(AspenIndex.open(client, AspenDirectoryFactory.indexName(uuid, 0))(
      using executionContext), 30.seconds)
    val straggler = AspenDirectory.open(index, clusterOptions().copy(holder = "straggler"))(using executionContext)
    try body
    finally
      straggler.stopLeaseRenewal()
      Try(straggler.close())

  private def pending(cluster: TestCluster): Map[String, Int] =
    AspenDeletions.get(cluster.state().metadata.getProject(ProjectId.DEFAULT)).pending

  private def aspenIndexExists(name: String): Boolean =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)) match
      case Failure(_: NoSuchIndex) => false
      case Failure(e) => throw e
      case _ => true

  /** Polls `condition` every 100 ms until it holds, failing after `timeout` */
  private def eventually(timeout: FiniteDuration, what: String)(condition: => Boolean): Unit =
    val deadline = timeout.fromNow
    while !condition do
      if deadline.isOverdue() then
        fail(s"$what did not happen within $timeout")
      Thread.sleep(100)

  /** Waits until every shard's Aspen index of `uuid` is gone and no deletion is pending */
  private def awaitDeleted(cluster: TestCluster, uuid: String, timeout: FiniteDuration = 30.seconds): Unit =
    eventually(timeout, s"deleting the Aspen indexes of $uuid"):
      (0 until Shards).forall(s => !aspenIndexExists(AspenDirectoryFactory.indexName(uuid, s))) &&
        pending(cluster).isEmpty

  /** A node that is not the elected master */
  private def nonMaster(cluster: TestCluster): Int = cluster.running.find(_ != cluster.master).get

  atest("deleting an index deletes every shard's Aspen index, clears the entry and logs it"):
    withAspenCluster(3): cluster =>
      // Captured once the nodes are up: a node's start reconfigures logging
      LogCapture(classOf[AspenIndexCleaner]): logged =>
        create(cluster, "doomed", aspenIndex(Shards))
        indexDocs(cluster, "doomed", 0 until 20)
        val uuid = cluster.indexUUID("doomed")
        (0 until Shards).foreach(s => aspenIndexExists(AspenDirectoryFactory.indexName(uuid, s)) shouldBe true)
        delete(cluster, Seq("doomed"))
        awaitDeleted(cluster, uuid)
        logged() should contain(s"deleted the Aspen indexes of index [$uuid]")

  atest("deleting an index with unassigned shards still deletes its Aspen indexes"):
    withAspenCluster(3): cluster =>
      val node = nonMaster(cluster)
      create(cluster, "red", pinnedTo(cluster, node))
      indexDocs(cluster, "red", 0 until 20)
      val uuid = cluster.indexUUID("red")
      cluster.stopNode(node)
      cluster.state().routingTable(ProjectId.DEFAULT).index("red").allPrimaryShardsActive shouldBe false
      delete(cluster, Seq("red"))
      awaitDeleted(cluster, uuid)
      succeed

  atest("Review Focus 4: deleting a closed Aspen index deletes its Aspen indexes"):
    withAspenCluster(2): cluster =>
      create(cluster, "closed", aspenIndex(Shards))
      indexDocs(cluster, "closed", 0 until 20)
      val uuid = cluster.indexUUID("closed")
      cluster.client(cluster.master).admin().indices().prepareClose("closed").get().isAcknowledged shouldBe true
      cluster.waitForGreen("closed")
      delete(cluster, Seq("closed"))
      awaitDeleted(cluster, uuid)
      succeed

  atest("a master failover during deletion still completes it"):
    // Five nodes: with one crashed and the master stopped, three remain, a majority of any voting configuration the
    // cluster can have by then
    withAspenCluster(5): cluster =>
      val holder = nonMaster(cluster)
      create(cluster, "failover", pinnedTo(cluster, holder))
      indexDocs(cluster, "failover", 0 until 20)
      val uuid = cluster.indexUUID("failover")
      cluster.crashNode(holder)
      val master = cluster.master
      withStraggler(uuid):
        delete(cluster, Seq("failover"), avoid = Some(master))
        pending(cluster) shouldBe Map(uuid -> Shards)
        cluster.stopNode(master)
        cluster.master should not be master
      awaitDeleted(cluster, uuid)
      succeed

  atest("a straggler's live lease is overridden by a forced delete once leaseExpiry and the margin have passed"):
    withAspenCluster(3): cluster =>
      create(cluster, "straggler", aspenIndex(Shards))
      val uuid = cluster.indexUUID("straggler")
      val name = AspenDirectoryFactory.indexName(uuid, 0)
      val options = clusterOptions()
      // A directory that keeps renewing its lease, as a node that has not noticed the deletion would
      val index = Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)
      val straggler = AspenDirectory.open(index, options.copy(holder = "straggler"))(using executionContext)
      try
        val start = System.nanoTime()
        delete(cluster, Seq("straggler"))
        awaitDeleted(cluster, uuid)
        val took = (System.nanoTime() - start).nanos
        info(s"deleted past the straggler's lease in ${took.toMillis} ms")
        // Unforced attempts fail while its lease lives; the forced one comes leaseExpiry + 5 s after the entry
        took should be >= (options.leaseExpiry + AspenIndexCleaner.ForceMargin - 1.second)
      finally
        straggler.stopLeaseRenewal()
        Try(straggler.close())
      succeed

  atest("deleting a plain index with an Aspen one adds one entry"):
    withAspenCluster(3): cluster =>
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 1)
        .put("index.number_of_replicas", 0).build())
      create(cluster, "slow", aspenIndex(Shards))
      val slow = cluster.indexUUID("slow")
      // Its entry stays while a straggler holds a lease, so the entries the deletion added can be seen
      withStraggler(slow):
        delete(cluster, Seq("plain", "slow"))
        pending(cluster) shouldBe Map(slow -> Shards)
      awaitDeleted(cluster, slow)
      succeed
