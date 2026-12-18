package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.metadata.{IndexMetadata, Metadata, ProjectId, ProjectMetadata}
import org.elasticsearch.cluster.node.{DiscoveryNode, DiscoveryNodeRole, DiscoveryNodes, VersionInformation}
import org.elasticsearch.cluster.service.MasterServiceTaskQueue
import org.elasticsearch.cluster.{ClusterChangedEvent, ClusterName, ClusterState, NotMasterException}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.common.transport.TransportAddress
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.IndexVersion
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.InetAddress
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentLinkedQueue, Executors, TimeUnit}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** `AspenIndexCleaner`'s handling of its cluster state tasks, over a queue that only records the tasks submitted to it
  * (and answers each through `onSubmit`) and a fixed applied state
  */
class AspenIndexCleanerSuite extends AnyFunSuite with Matchers:
  EsLogging.ensure()

  private val local = new DiscoveryNode("n1", "n1", new TransportAddress(InetAddress.getLoopbackAddress, 9300),
    java.util.Map.of(), java.util.Set.of(DiscoveryNodeRole.MASTER_ROLE, DiscoveryNodeRole.DATA_ROLE),
    VersionInformation.CURRENT)

  /** A submitted task, and when it was submitted (`System.nanoTime`) */
  private final case class Submitted(source: String, task: AspenIndexCleaner.Task, at: Long)

  private final class RecordingQueue(onSubmit: Submitted => Unit) extends MasterServiceTaskQueue[AspenIndexCleaner.Task]:
    val submitted = ConcurrentLinkedQueue[Submitted]()

    override def submitTask(source: String, task: AspenIndexCleaner.Task, timeout: TimeValue): Unit =
      val s = Submitted(source, task, System.nanoTime())
      submitted.add(s)
      onSubmit(s)

  private def aspenIndex(name: String, uuid: String): IndexMetadata =
    IndexMetadata.builder(name)
      .settings(Settings.builder()
        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
        .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
        .put(AspenStoreSettings.Enabled.getKey, true)
        .put("index.store.type", AspenPlugin.StoreType))
      .numberOfShards(2)
      .numberOfReplicas(0)
      .build()

  /** A state in which this node is the elected master (or not), with `indices` and `deletions` */
  private def state(indices: Seq[IndexMetadata], deletions: AspenDeletions = AspenDeletions.Empty,
                    master: Boolean = true): ClusterState =
    val project = ProjectMetadata.builder(ProjectId.DEFAULT)
    indices.foreach(project.put(_, false))
    if deletions.pending.nonEmpty then
      project.putCustom(AspenDeletions.TYPE, deletions)
    val nodes = DiscoveryNodes.builder().add(local).localNodeId(local.getId)
    if master then nodes.masterNodeId(local.getId)
    ClusterState.builder(ClusterName.DEFAULT).nodes(nodes).metadata(Metadata.builder().put(project)).build()

  private def pending(s: ClusterState): Map[String, Int] = AspenDeletions.get(s.metadata.getProject(ProjectId.DEFAULT))
    .pending

  /** Runs `body` with a cleaner applying `applied`, its recording queue, and a count of `node` calls */
  private def withCleaner[T](applied: ClusterState, onSubmit: Submitted => Unit)
                            (body: (AspenIndexCleaner, RecordingQueue, AtomicInteger) => T): T =
    val pool = Executors.newScheduledThreadPool(2)
    try
      val queue = RecordingQueue(onSubmit)
      val nodeCalls = AtomicInteger()
      val cleaner = new AspenIndexCleaner(() => applied, _ => queue, pool,
        (delay, task) => pool.schedule(task, delay.toMillis, TimeUnit.MILLISECONDS),
        () => { nodeCalls.incrementAndGet(); None })
      body(cleaner, queue, nodeCalls)
    finally
      pool.shutdownNow()
      pool.awaitTermination(10, TimeUnit.SECONDS)

  private def adds(queue: RecordingQueue): Seq[Submitted] =
    queue.submitted.asScala.toSeq.filter(_.source.startsWith("aspen-deletions: add"))

  private def eventually(timeout: FiniteDuration)(condition: => Boolean): Unit =
    val deadline = timeout.fromNow
    while !condition && deadline.hasTimeLeft() do
      Thread.sleep(20)
    assert(condition, s"not within $timeout")

  private val deletedFrom = state(Seq(aspenIndex("a", "U1")))
  private val deletedState = state(Seq.empty)

  test("a deletion of an Aspen index submits one task adding its UUID and shard count; a plain index adds none"):
    val plain = IndexMetadata.builder("p").settings(Settings.builder()
      .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
      .put(IndexMetadata.SETTING_INDEX_UUID, "P1")).numberOfShards(1).numberOfReplicas(0).build()
    val from = state(Seq(aspenIndex("a", "U1"), plain))
    withCleaner(deletedState, _ => ()): (cleaner, queue, _) =>
      cleaner.clusterChanged(new ClusterChangedEvent("delete", deletedState, from))
      val Seq(add) = adds(queue)
      pending(add.task.execute(deletedState)) shouldBe Map("U1" -> 2)

  test("NotMasterException on recording a deletion ends it: no resubmission"):
    withCleaner(deletedState, s => if s.source.contains("add") then s.task.onFailure(new NotMasterException("stepped down"))):
      (cleaner, queue, _) =>
        cleaner.clusterChanged(new ClusterChangedEvent("delete", deletedState, deletedFrom))
        Thread.sleep(1500)
        adds(queue).size shouldBe 1

  test("any failure once this node is no longer master ends it too"):
    val follower = state(Seq.empty, master = false)
    withCleaner(follower, s => if s.source.contains("add") then s.task.onFailure(new RuntimeException("publication failed"))):
      (cleaner, queue, _) =>
        cleaner.clusterChanged(new ClusterChangedEvent("delete", deletedState, deletedFrom))
        Thread.sleep(1500)
        adds(queue).size shouldBe 1

  test("another failure while still master is resubmitted after a backoff, not at once"):
    val failures = AtomicInteger()
    withCleaner(deletedState, s =>
      if s.source.contains("add") && failures.getAndIncrement() == 0 then
        s.task.onFailure(new RuntimeException("injected"))
    ): (cleaner, queue, _) =>
      cleaner.clusterChanged(new ClusterChangedEvent("delete", deletedState, deletedFrom))
      Thread.sleep(300)
      adds(queue).size shouldBe 1
      eventually(5.seconds)(adds(queue).size == 2)
      val Seq(first, second) = adds(queue)
      (second.at - first.at).nanos should be >= 900.millis

  test("recording skips an index whose UUID is in the cluster state again"):
    withCleaner(deletedState, _ => ()): (cleaner, queue, _) =>
      cleaner.clusterChanged(new ClusterChangedEvent("delete", deletedState, deletedFrom))
      val Seq(add) = adds(queue)
      pending(add.task.execute(deletedState)) shouldBe Map("U1" -> 2)
      pending(add.task.execute(deletedFrom)) shouldBe empty

  test("a pending entry whose index is in the cluster state again is dropped, and its Aspen indexes kept"):
    val imported = state(Seq(aspenIndex("a", "U1")), AspenDeletions(Map("U1" -> 2, "U2" -> 1)))
    withCleaner(imported, _ => ()): (cleaner, queue, nodeCalls) =>
      cleaner.clusterChanged(new ClusterChangedEvent("import dangling", imported, deletedState))
      val drops = queue.submitted.asScala.toSeq.filter(_.source == "aspen-deletions: drop [U1]")
      drops.size shouldBe 1
      pending(drops.head.task.execute(imported)) shouldBe Map("U2" -> 1)
      // Only U2's deletion ran (and found no client): nothing touched U1's Aspen indexes
      eventually(5.seconds)(nodeCalls.get == 1)
      Thread.sleep(200)
      nodeCalls.get shouldBe 1
      // A second cluster state while the drop is in flight submits no second one
      cleaner.clusterChanged(new ClusterChangedEvent("again", imported, imported))
      queue.submitted.asScala.count(_.source == "aspen-deletions: drop [U1]") shouldBe 1

  test("a node that is not master does nothing"):
    val follower = state(Seq.empty, AspenDeletions(Map("U2" -> 1)), master = false)
    withCleaner(follower, _ => ()): (cleaner, queue, nodeCalls) =>
      cleaner.clusterChanged(new ClusterChangedEvent("delete", follower, state(Seq(aspenIndex("a", "U1")), master = false)))
      Thread.sleep(300)
      queue.submitted.asScala shouldBe empty
      nodeCalls.get shouldBe 0
