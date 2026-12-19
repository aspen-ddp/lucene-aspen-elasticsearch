package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.common.Priority
import org.elasticsearch.common.settings.Settings
import org.scalatest.Assertions.*

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/** Operations the cluster suites share, on an Aspen index of `shards` shards and no replicas */
object AspenClusterOps:
  def aspenIndex(shards: Int, extra: (String, String)*): Settings =
    val b = Settings.builder()
      .put("index.number_of_shards", shards)
      .put(AspenStoreSettings.Enabled.getKey, true)
    extra.foreach((k, v) => b.put(k, v))
    b.build()

  def create(cluster: TestCluster, index: String, settings: Settings): Unit =
    cluster.client(cluster.running.head).admin().indices().prepareCreate(index).setSettings(settings).get()
    cluster.waitForGreen(index)

  /** Indexes documents `ids` in one bulk request, waiting until they are searchable; fails on any item's failure */
  def indexDocs(cluster: TestCluster, index: String, ids: Range): Unit =
    val bulk = cluster.client(cluster.master).prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL)
    for i <- ids do
      bulk.add(new IndexRequest(index).id(i.toString).source(Map[String, Any]("n" -> i).asJava))
    val response = bulk.get()
    if response.hasFailures then
      fail(response.buildFailureMessage())

  /** Waits until `index` is green with no shard relocating or initializing, every task queued so far run by the
    * master: since primaries move, the balancer may still be moving a shard of a green index (a restarted node's share,
    * or a shard placed off its desired node after a failed allocation)
    */
  def waitForSettled(cluster: TestCluster, index: String): Unit =
    val timeout = TestCluster.timeValue(TestCluster.Timeout)
    val health = cluster.client(cluster.master).admin().cluster().prepareHealth(timeout, index)
      .setWaitForGreenStatus().setWaitForNoRelocatingShards(true).setWaitForNoInitializingShards(true)
      .setWaitForEvents(Priority.LANGUID).setTimeout(timeout).get()
    if health.isTimedOut then
      fail(s"$index did not settle: ${health.getStatus}, ${health.getRelocatingShards} relocating, " +
        s"${health.getInitializingShards} initializing")

  def count(cluster: TestCluster, index: String): Long =
    cluster.client(cluster.master).prepareSearch(index).setSize(0).setTrackTotalHits(true).get()
      .getHits.getTotalHits.value()

  /** A node holding a shard of `index` that is not the elected master */
  def victim(cluster: TestCluster, index: String, shards: Int): Int =
    val master = cluster.master
    (0 until shards).map(cluster.nodeOf(index, _)).find(_ != master)
      .getOrElse(fail(s"Every shard of $index is on the master"))

  def shardsOf(cluster: TestCluster, index: String): Seq[ShardRouting] =
    cluster.state(cluster.master).routingTable(ProjectId.DEFAULT).allShards(index).asScala.toSeq

  /** Records, from now on, every copy of `index` the master sees with a failed allocation behind it (a failed shard is
    * unassigned, then initializing again, its `UnassignedInfo` counting the failure until it starts)
    */
  def watchFailedAllocations(cluster: TestCluster, index: String): ConcurrentLinkedQueue[String] =
    val failed = ConcurrentLinkedQueue[String]()
    cluster.clusterService(cluster.master).addListener: event =>
      Option(event.state.routingTable(ProjectId.DEFAULT).index(index)).foreach: table =>
        table.allShards().iterator().asScala.flatMap(_.allShards().iterator().asScala).foreach: shard =>
          Option(shard.unassignedInfo).filter(_.failedAllocations > 0).foreach(info => failed.add(s"$shard: $info"))
    failed

  /** The `write.lock` waits node `i` has had so far */
  def lockWaits(cluster: TestCluster, i: Int): Int =
    TestAspenSystems.writeLockWaits(cluster.systemId.get, cluster.nodeName(i)).size
