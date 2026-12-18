package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenIndex, IndexInUse, NoSuchIndex}
import org.elasticsearch.cluster.{ClusterChangedEvent, ClusterState, ClusterStateListener, ClusterStateTaskExecutor,
  ClusterStateTaskListener, NotMasterException, SimpleBatchedExecutor}
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.cluster.service.{ClusterService, MasterServiceTaskQueue}
import org.elasticsearch.common.Priority
import org.elasticsearch.core.{TimeValue, Tuple}
import org.elasticsearch.logging.LogManager
import org.elasticsearch.threadpool.ThreadPool

import java.util.concurrent.{ConcurrentHashMap, Executor, RejectedExecutionException}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** Deletes the shards' Aspen indexes of deleted `index.aspen.enabled` indices. Registered on every node, it acts only
  * while the node is the elected master, from cluster state, so deletions survive crashes and master failover; a node
  * merely dropping a shard deletes nothing:
  *
  *   - when a cluster state deletes Aspen indices, it submits a task adding each one's UUID and shard count (from the
  *     previous state's `IndexMetadata`) to its project's `AspenDeletions`;
  *   - a pending entry whose index UUID is an index of its project again (a dangling index imported) is dropped from
  *     `AspenDeletions`, and its Aspen indexes kept;
  *   - for each other pending entry not already being deleted on this node, on the `generic` pool, it deletes
  *     `elasticsearch/<uuid>/<n>` for every shard number (`NoSuchIndex` counts as done): unforced, retried every second
  *     while `IndexInUse`, until `leaseExpiry + ForceMargin` after this node first saw the entry, then forced; any
  *     other failure is retried with backoff (1 s doubling to 30 s), logged at warn. When every shard is done it logs
  *     so at info and submits a task removing the entry.
  *
  * A newly elected master processes every entry already pending, with its own clock for the force deadline (leases may
  * still be live). On a node without `aspen.client.config` it warns once per entry and tries again on the next cluster
  * state change. Its cluster state tasks go through one batched queue, as Elasticsearch requires of new code. See
  * "Deleting Aspen indexes" in docs/Design.md
  *
  * @param appliedState the node's last applied cluster state (`ClusterService.state`)
  * @param newQueue     makes the cleaner's task queue from its executor (`ClusterService.createTaskQueue`)
  * @param generic      where deletions run (the `generic` pool): `node` may block
  * @param schedule     runs a task on `generic` after a delay, unless the node is shutting down
  * @param node         the node's Aspen client (`AspenPlugin.aspenNode`): `None` without `aspen.client.config`; may
  *                     block and fail `IOException` while Aspen is unreachable
  */
final class AspenIndexCleaner(appliedState: () => ClusterState,
                              newQueue: ClusterStateTaskExecutor[AspenIndexCleaner.Task] =>
                                MasterServiceTaskQueue[AspenIndexCleaner.Task],
                              generic: Executor, schedule: (FiniteDuration, Runnable) => Unit,
                              node: () => Option[AspenNode])
    extends ClusterStateListener:
  import AspenIndexCleaner.*

  private val queue = newQueue(TaskExecutor)

  /** Whether the last cluster state applied had this node as elected master. Applier thread only */
  private var managing = false

  /** Bumped each time this node stops being the elected master: a deletion started before stops */
  @volatile private var term = 0L

  /** The deletions running on this node, by index UUID */
  private val inFlight = new ConcurrentHashMap[String, Deletion]()

  /** When this node, as master, first saw each pending entry (`System.nanoTime`) */
  private val firstSeen = new ConcurrentHashMap[String, java.lang.Long]()

  /** The entries this node has warned it cannot delete, having no Aspen client */
  private val warnedNoClient = ConcurrentHashMap.newKeySet[String]()

  /** The entries whose index is in the cluster state again, with a task removing them submitted and not yet done */
  private val dropping = ConcurrentHashMap.newKeySet[String]()

  override def clusterChanged(event: ClusterChangedEvent): Unit =
    if !event.localNodeMaster then
      if managing then
        managing = false
        term += 1
        inFlight.clear()
        firstSeen.clear()
        warnedNoClient.clear()
        dropping.clear()
    else
      managing = true
      val previous = event.previousState.metadata
      val deleted = event.indicesDeleted.asScala.toSeq
        .flatMap(i => previous.lookupProject(i).toScala.flatMap(p => Option(p.index(i)).map(p.id -> _)))
        .filter(_._2.getSettings.getAsBoolean(AspenStoreSettings.Enabled.getKey, false))
        .groupMap(_._1)((_, m) => m.getIndexUUID -> m.getNumberOfShards)
      deleted.foreach((project, entries) => record(project, entries.toMap))
      val projects = event.state.metadata.projects.asScala
      val pending = projects.toSeq.flatMap((id, p) => AspenDeletions.get(p).pending.map((uuid, n) => (id, uuid, n)))
      val uuids = pending.map(_._2).toSet.asJava
      firstSeen.keySet.retainAll(uuids)
      warnedNoClient.retainAll(uuids)
      val live = pending.map(_._1).distinct.map(p => p -> liveIndexUUIDs(event.state, p)).toMap
      pending.foreach: (project, uuid, shards) =>
        if live(project).contains(uuid) then
          // A deletion already running stops at its next step
          inFlight.remove(uuid)
          firstSeen.remove(uuid)
          drop(project, uuid)
        else
          firstSeen.putIfAbsent(uuid, System.nanoTime())
          val deletion = Deletion(project, uuid, shards, term)
          if inFlight.putIfAbsent(uuid, deletion) == null then
            onGeneric(deletion.attempt())

  /** Submits the task adding `entries` (index UUID to shard count) to `project`'s `AspenDeletions`, skipping any whose
    * index is in the project (again). A failure is retried after `backoff` (doubled for the next time, up to
    * `MaxBackoff`) while this node is still the master; `NotMasterException`, or any failure once it is not, ends it:
    * the next master does not know of them (the known gap in docs/Design.md)
    */
  private def record(project: ProjectId, entries: Map[String, Int], backoff: FiniteDuration = InitialBackoff): Unit =
    val uuids = entries.keys.toSeq.sorted.mkString("[", ", ", "]")
    def lost(e: Exception): Unit =
      log.info(s"This node is no longer the master, so it leaves the Aspen indexes of deleted indices $uuids to the " +
        "next one, which deletes them only if it saw the deletion (see \"A master crash between the deletion and its " +
        s"entry\" in docs/Design.md): $e")
    queue.submitTask(s"aspen-deletions: add $uuids", new Task:
      override def execute(state: ClusterState): ClusterState =
        val live = liveIndexUUIDs(state, project)
        val deletions = AspenDeletions.get(state.metadata.getProject(project))
        AspenDeletions.put(state, project, deletions.adding(entries.filter((uuid, _) => !live.contains(uuid))))

      override def onFailure(e: Exception): Unit =
        e match
          case _: NotMasterException => lost(e)
          case _ if !stillMaster => lost(e)
          case _ =>
            log.warn(s"Recording the Aspen indexes of deleted indices $uuids for deletion failed; retrying in $backoff",
              e)
            later(backoff):
              if stillMaster then record(project, entries, (backoff * 2).min(MaxBackoff)) else lost(e)
    , null)

  /** Submits the task removing the entry of `uuid`, an index in the cluster state again, unless one is in flight */
  private def drop(project: ProjectId, uuid: String): Unit =
    if dropping.add(uuid) then
      log.warn(s"Index $uuid, pending deletion of its Aspen indexes, is in the cluster state again (a dangling index " +
        "imported): its Aspen indexes are kept and its entry is removed from aspen_deletions")
      queue.submitTask(s"aspen-deletions: drop [$uuid]", new Task:
        override def execute(state: ClusterState): ClusterState =
          AspenDeletions.put(state, project, AspenDeletions.get(state.metadata.getProject(project)).removing(uuid))

        // Tried again on the next cluster state change, while the entry is still there
        override def onFailure(e: Exception): Unit = dropping.remove(uuid)

        override def succeeded(): Unit = dropping.remove(uuid)
      , null)

  private def stillMaster: Boolean = Try(appliedState().nodes.isLocalNodeElectedMaster).getOrElse(false)

  /** Runs `f` on the `generic` pool; nothing if the node is closing */
  private def onGeneric(f: => Unit): Unit =
    try generic.execute(() => f)
    catch case _: RejectedExecutionException => ()

  /** Runs `f` on the `generic` pool after `delay`; nothing if the node is closing */
  private def later(delay: FiniteDuration)(f: => Unit): Unit =
    try schedule(delay, () => f)
    catch case _: RejectedExecutionException => ()

  /** Deleting one pending entry's Aspen indexes, while this node is the master of `term` */
  private final class Deletion(project: ProjectId, uuid: String, shards: Int, term: Long):
    /** The shard numbers whose Aspen index may still exist */
    private val remaining = ConcurrentHashMap.newKeySet[Int]()
    (0 until shards).foreach(remaining.add)

    /** The delay before retrying after a failure other than `IndexInUse` */
    @volatile private var backoff: FiniteDuration = InitialBackoff

    /** Whether this deletion is still this node's for its entry: the node has stayed master */
    private def current: Boolean = term == AspenIndexCleaner.this.term && (inFlight.get(uuid) eq this)

    private def finish(): Unit = inFlight.remove(uuid, this)

    /** One attempt at every remaining shard; on the `generic` pool */
    def attempt(): Unit =
      if current then
        try
          node() match
            case None =>
              if warnedNoClient.add(uuid) then
                log.warn(s"Cannot delete the Aspen indexes of deleted index $uuid: this master has no " +
                  s"${AspenNodeSettings.ClientConfig.getKey}. It tries again on the next cluster state change")
              finish()
            case Some(n) => deleteRemaining(n)
        catch case NonFatal(e) => failed(Seq(e))

    private def deleteRemaining(n: AspenNode): Unit =
      given ExecutionContext = n.executionContext
      val seen = Option(firstSeen.get(uuid)).map(_.longValue).getOrElse(System.nanoTime())
      val force = (System.nanoTime() - seen).nanos >= n.options.leaseExpiry + ForceMargin
      if force && !remaining.isEmpty then
        log.info(s"Deleting the Aspen indexes of deleted index $uuid forcibly: leaseExpiry and $ForceMargin have " +
          "passed, so any node still holding one is fenced")
      val attempts = remaining.asScala.toSeq.sorted.map: shard =>
        val name = AspenDirectoryFactory.indexName(uuid, shard)
        Future.unit.flatMap(_ => AspenIndex.delete(n.client, name, force, n.options))
          .recover { case _: NoSuchIndex => () }
          .transform(result => Success(shard -> result))
      Future.sequence(attempts).foreach: results =>
        onGeneric:
          results.foreach:
            case (shard, Success(_)) => remaining.remove(shard)
            case _ => ()
          val failures = results.collect { case (_, Failure(e)) => e }
          if failures.isEmpty then
            remove()
          else if !force && failures.forall(_.isInstanceOf[IndexInUse]) then
            val untilForce = n.options.leaseExpiry + ForceMargin - (System.nanoTime() - seen).nanos
            later(InUseRetry.min(untilForce.max(Duration.Zero)))(attempt())
          else
            failed(failures)

    /** Logs `failures` and retries after the backoff, doubled for the next time up to `MaxBackoff` */
    private def failed(failures: Seq[Throwable]): Unit =
      if current then
        val e = failures.head
        failures.tail.foreach(e.addSuppressed)
        log.warn(s"Deleting the Aspen indexes of deleted index $uuid failed; retrying in $backoff", e)
        val delay = backoff
        backoff = (backoff * 2).min(MaxBackoff)
        later(delay)(attempt())

    /** Submits the task removing the entry, every shard's Aspen index being gone */
    private def remove(): Unit =
      if current then
        log.info(s"deleted the Aspen indexes of index [$uuid]")
        queue.submitTask(s"aspen-deletions: remove [$uuid]", new Task:
          override def execute(state: ClusterState): ClusterState =
            AspenDeletions.put(state, project, AspenDeletions.get(state.metadata.getProject(project)).removing(uuid))

          override def onFailure(e: Exception): Unit =
            e match
              // The next master finds the entry and completes it, quickly as the indexes are gone
              case _: NotMasterException => finish()
              case _ => failed(Seq(e))

          override def succeeded(): Unit = finish()
        , null)

object AspenIndexCleaner:
  private val log = LogManager.getLogger(classOf[AspenIndexCleaner])

  /** A cleaner over the node's cluster service and thread pool */
  def apply(clusterService: ClusterService, threadPool: ThreadPool, node: () => Option[AspenNode]): AspenIndexCleaner =
    new AspenIndexCleaner(() => clusterService.state(),
      executor => clusterService.createTaskQueue("aspen-deletions", Priority.NORMAL, executor),
      threadPool.generic(),
      (delay, task) => threadPool.scheduleUnlessShuttingDown(TimeValue.timeValueMillis(delay.toMillis),
        threadPool.generic(), task),
      node)

  /** One of the cleaner's cluster state updates: `execute` maps the state, `succeeded` runs once it is published */
  abstract class Task extends ClusterStateTaskListener:
    def execute(state: ClusterState): ClusterState

    def succeeded(): Unit = ()

  /** Runs each task of a batch in turn */
  private object TaskExecutor extends SimpleBatchedExecutor[Task, Void]:
    override def executeTask(task: Task, clusterState: ClusterState): Tuple[ClusterState, Void] =
      Tuple.tuple(task.execute(clusterState), null)

    override def taskSucceeded(task: Task, result: Void): Unit = task.succeeded()

  /** The UUIDs of the indices of `project` in `state`; none if the project is gone */
  private def liveIndexUUIDs(state: ClusterState, project: ProjectId): Set[String] =
    state.metadata.projects.asScala.get(project).toSeq.flatMap(_.indices.values.asScala.map(_.getIndexUUID)).toSet

  /** How long past `leaseExpiry`, from when the master first saw an entry, deletion stays unforced */
  val ForceMargin: FiniteDuration = 5.seconds

  /** How soon an unforced deletion that found an index in use tries again */
  private val InUseRetry: FiniteDuration = 1.second

  private val InitialBackoff: FiniteDuration = 1.second
  private val MaxBackoff: FiniteDuration = 30.seconds
