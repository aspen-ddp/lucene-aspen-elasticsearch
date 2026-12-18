package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenIndex, IndexConfig, NoSuchIndex}
import org.apache.lucene.store.Directory
import org.elasticsearch.cluster.metadata.{Metadata, ProjectId, ProjectMetadata}
import org.elasticsearch.cluster.node.{DiscoveryNode, DiscoveryNodeRole, DiscoveryNodes, VersionInformation}
import org.elasticsearch.cluster.service.MasterServiceTaskQueue
import org.elasticsearch.cluster.{ClusterChangedEvent, ClusterName, ClusterState}
import org.elasticsearch.common.transport.TransportAddress
import org.elasticsearch.core.TimeValue

import java.io.IOException
import java.net.InetAddress
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentLinkedQueue, Executors, TimeUnit}
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

/** `AspenIndexCleaner` deleting pending entries' Aspen indexes in an in-memory Aspen system: every shard deleted (a
  * missing one counting as done), an index in use retried unforced and then forced, a deletion stopped when the node
  * stops being master, and other failures retried after a backoff. Its cluster state tasks are only recorded
  */
class AspenIndexCleanerDeletionSuite extends AspenElasticsearchSuite:
  EsLogging.ensure()

  private val local = new DiscoveryNode("n1", "n1", new TransportAddress(InetAddress.getLoopbackAddress, 9300),
    java.util.Map.of(), java.util.Set.of(DiscoveryNodeRole.MASTER_ROLE, DiscoveryNodeRole.DATA_ROLE),
    VersionInformation.CURRENT)

  /** A state with no indices and `pending` deletions, in which this node is the elected master (or not) */
  private def state(pending: Map[String, Int], master: Boolean = true): ClusterState =
    val project = ProjectMetadata.builder(ProjectId.DEFAULT)
    if pending.nonEmpty then
      project.putCustom(AspenDeletions.TYPE, AspenDeletions(pending))
    val nodes = DiscoveryNodes.builder().add(local).localNodeId(local.getId)
    if master then nodes.masterNodeId(local.getId)
    ClusterState.builder(ClusterName.DEFAULT).nodes(nodes).metadata(Metadata.builder().put(project)).build()

  private final case class Submitted(source: String, task: AspenIndexCleaner.Task, at: Long)

  private final class RecordingQueue extends MasterServiceTaskQueue[AspenIndexCleaner.Task]:
    val submitted = ConcurrentLinkedQueue[Submitted]()

    override def submitTask(source: String, task: AspenIndexCleaner.Task, timeout: TimeValue): Unit =
      submitted.add(Submitted(source, task, System.nanoTime()))

    def removal(uuid: String): Option[Submitted] =
      submitted.asScala.find(_.source == s"aspen-deletions: remove [$uuid]")

  /** A node over the test system whose leases expire after `leaseExpiry` */
  private def aspenNode(leaseExpiry: FiniteDuration = 1.second): AspenNode =
    val o = AspenNode.directoryOptions("n1")
    new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096),
      o.copy(leaseExpiry = leaseExpiry, leaseRenewInterval = leaseExpiry / 3))(using executionContext)

  /** Runs `body` with a cleaner applying `applied`, whose client is `node` (counting its calls) */
  private def withCleaner[T](applied: ClusterState, node: Int => Option[AspenNode])
                            (body: (AspenIndexCleaner, RecordingQueue, AtomicInteger) => T): T =
    val pool = Executors.newScheduledThreadPool(2)
    try
      val queue = RecordingQueue()
      val calls = AtomicInteger()
      val cleaner = new AspenIndexCleaner(() => applied, _ => queue, pool,
        (delay, task) => pool.schedule(task, delay.toMillis, TimeUnit.MILLISECONDS),
        () => node(calls.incrementAndGet()))
      body(cleaner, queue, calls)
    finally
      pool.shutdownNow()
      pool.awaitTermination(10, TimeUnit.SECONDS)

  /** Opens (creating) shard `shard`'s Aspen index of `uuid`, holding its lease until closed */
  private def openShard(n: AspenNode, uuid: String, shard: Int): Directory =
    Await.result(AspenDirectoryFactory.openOrCreate(n, AspenDirectoryFactory.indexName(uuid, shard), n.options,
      () => true), 30.seconds)

  private def exists(n: AspenNode, uuid: String, shard: Int): Boolean =
    Try(Await.result(AspenIndex.open(client, AspenDirectoryFactory.indexName(uuid, shard), n.options)(
      using executionContext), 30.seconds)) match
      case Success(_) => true
      case Failure(_: NoSuchIndex) => false
      case Failure(e) => throw e

  private def eventually[T](timeout: FiniteDuration)(found: => Option[T]): T =
    val deadline = timeout.fromNow
    var result = found
    while result.isEmpty && deadline.hasTimeLeft() do
      Thread.sleep(50)
      result = found
    result.getOrElse(fail(s"not within $timeout"))

  atest("every shard's Aspen index is deleted, a missing one counting as done, then the entry's removal submitted"):
    val n = aspenNode()
    val uuid = UUID.randomUUID().toString
    blockingly:
      openShard(n, uuid, 0).close()
      val pending = state(Map(uuid -> 2))
      withCleaner(pending, _ => Some(n)): (cleaner, queue, _) =>
        cleaner.clusterChanged(new ClusterChangedEvent("pending", pending, state(Map.empty)))
        val removal = eventually(20.seconds)(queue.removal(uuid))
        exists(n, uuid, 0) shouldBe false
        AspenDeletions.get(removal.task.execute(pending).metadata.getProject(ProjectId.DEFAULT)).pending shouldBe empty

  atest("an index in use is retried unforced, then deleted forcibly once leaseExpiry + ForceMargin have passed"):
    val n = aspenNode(leaseExpiry = 1.second)
    val uuid = UUID.randomUUID().toString
    blockingly:
      val held = openShard(n, uuid, 0)
      try
        val pending = state(Map(uuid -> 1))
        withCleaner(pending, _ => Some(n)): (cleaner, queue, calls) =>
          val start = System.nanoTime()
          cleaner.clusterChanged(new ClusterChangedEvent("pending", pending, state(Map.empty)))
          val removal = eventually(30.seconds)(queue.removal(uuid))
          (removal.at - start).nanos should be >= (1.second + AspenIndexCleaner.ForceMargin - 200.millis)
          // Unforced attempts about every second until then
          calls.get should be >= 4
          exists(n, uuid, 0) shouldBe false
      finally Try(held.close())

  atest("a deletion stops when its node stops being master, even once its index is no longer in use"):
    val n = aspenNode(leaseExpiry = 1.second)
    val uuid = UUID.randomUUID().toString
    blockingly:
      val held = openShard(n, uuid, 0)
      val pending = state(Map(uuid -> 1))
      withCleaner(pending, _ => Some(n)): (cleaner, queue, calls) =>
        cleaner.clusterChanged(new ClusterChangedEvent("pending", pending, state(Map.empty)))
        // At least one unforced attempt found the index in use
        eventually(10.seconds)(Option.when(calls.get >= 1)(()))
        Thread.sleep(300)
        cleaner.clusterChanged(new ClusterChangedEvent("stepped down", state(Map(uuid -> 1), master = false), pending))
        // Released: a deletion still running would now succeed unforced at its next attempt, a second later
        held.close()
        Thread.sleep(3000)
        queue.removal(uuid) shouldBe None
        exists(n, uuid, 0) shouldBe true

  atest("a failure other than IndexInUse is retried after a backoff, not at once"):
    val n = aspenNode()
    val uuid = UUID.randomUUID().toString
    blockingly:
      val pending = state(Map(uuid -> 1))
      withCleaner(pending, call => if call == 1 then throw new IOException("injected: unreachable") else Some(n)):
        (cleaner, queue, calls) =>
          val start = System.nanoTime()
          cleaner.clusterChanged(new ClusterChangedEvent("pending", pending, state(Map.empty)))
          val removal = eventually(20.seconds)(queue.removal(uuid))
          (removal.at - start).nanos should be >= 900.millis
          calls.get shouldBe 2
