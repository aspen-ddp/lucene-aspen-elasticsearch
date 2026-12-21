package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.{ActionListener, ActionListenerResponseHandler, ActionResponse}
import org.elasticsearch.action.support.{ActionFilters, ChannelActionListener, ThreadedActionListener, TransportAction}
import org.elasticsearch.cluster.service.ClusterService
import org.elasticsearch.common.io.stream.{StreamInput, StreamOutput}
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.seqno.{ReplicationTracker, RetentionLeaseNotFoundException, RetentionLeases}
import org.elasticsearch.index.shard.{IndexShard, ShardId}
import org.elasticsearch.indices.IndicesService
import org.elasticsearch.indices.recovery.{PeerRecoveryTargetService, RecoveryClusterStateDelay, RecoverySettings,
  RecoveryState, StatelessPrimaryRelocationAction}
import org.elasticsearch.injection.guice.Inject
import org.elasticsearch.logging.LogManager
import org.elasticsearch.tasks.{Task, TaskId}
import org.elasticsearch.threadpool.ThreadPool
import org.elasticsearch.transport.{AbstractTransportRequest, TransportRequestOptions, TransportService}

import java.util.concurrent.atomic.AtomicBoolean

/** Relocates the primary of an Aspen index copy-free: the source hands its Aspen index over to the target, which opens
  * it in place, at the same primary term. The fork sends a primary relocation on a store declaring
  * `sharesStoreAcrossCopies` (`AspenDirectoryFactory`) to `StatelessPrimaryRelocationAction`, run on the target node;
  * Elasticsearch registers a handler for it only in stateless mode, so the plugin registers this one.
  *
  * On the target (`doExecute`, holding the recovery): checks the request is for the shard's current allocation, on a
  * hot node with serve-first off waits for the copy to be local (`AspenServeFirstWait`, holding no thread; here,
  * before the source is contacted, since once the source has swapped its engine the index takes no writes until the
  * target's engine opens), then `prepareForIndexRecovery` and sends `StartAction` to the source, a child of the
  * recovery's task. Its reply ends the recovery, which peer recovery then marks done.
  *
  * On the source (`StartAction`, generic pool), once its cluster state is at least the target's: the shard must still
  * be a primary relocating to the target's node. First, with nothing blocked, `AspenPrimaryEngine.prepareForRelocation`
  * flushes, refreshes and publishes, so the flush under the block below has only what arrives meanwhile left to do; a
  * failure aborts the relocation. The routing is checked again (the relocation may have been cancelled during a long
  * pre-flush, and `relocated` checks it only once it holds every permit). Then `IndexShard.relocated` blocks every
  * operation, and runs the hand-off with every permit held:
  *   1. `AspenPrimaryEngine.prepareForHandoff`: flush and refresh, and the refresh's point published to Aspen. A
  *      refusal aborts the relocation before anything was released: the source keeps its writer and stays primary.
  *   1. The swap: the store is marked in `AspenHandoffs`, `IndexShard.resetEngine` replaces the primary engine by an
  *      `AspenSearchEngine` (closing the `IndexWriter` and releasing `write.lock`), and `AspenHandoffs.confirmReleased`
  *      confirms the release. From the mark on, any failure fails the source shard (`failShard`) before it reaches
  *      `relocated`: the source can no longer tell whether the target has taken the lock, so the cluster reallocates
  *      the primary at a higher term, which takes the lock from either.
  *   1. The primary context, with the target's checkpoint entry replaced by a copy of the source's own (the target
  *      opens exactly the source's flushed commit, and nothing else would mark it in sync), and the retention leases,
  *      after the target node's peer-recovery retention lease is replaced by a clone of the source's, are sent to the
  *      target (`HandoffAction`).
  *   1. The target runs its pre-recovery listeners, takes the leases, opens its engine (`AspenEngineFactory` sets the
  *      unchanged term as its token and takes the released `write.lock` at once) and activates the primary context;
  *      its reply completes the hand-off, and Elasticsearch takes the source out of primary mode. A failed reply fails
  *      the source shard first, and so does no reply within `indices.recovery.internal_action_timeout`.
  *   1. If `relocated` still fails after a successful hand-off (its last check finds the relocation cancelled or the
  *      shard closing, and it puts the source back in primary mode), the source, swapped, is failed before the
  *      failure is answered: a primary whose engine refuses every write must not stay in place.
  *
  * The source keeps answering searches with its search engine until the cluster state removes it; writes, `_update`s
  * and realtime gets reaching it later are retried (its engine refuses them with `AlreadyClosedException`), on the
  * target once the cluster state names it. Nothing is copied:
  * `_recovery` shows 0 files and 0 bytes
  */
final class TransportAspenPrimaryRelocationAction @Inject() (transportService: TransportService,
                                                             actionFilters: ActionFilters,
                                                             indicesService: IndicesService,
                                                             clusterService: ClusterService,
                                                             peerRecoveryTargetService: PeerRecoveryTargetService,
                                                             serveFirstWait: AspenServeFirstWait,
                                                             threadPool: ThreadPool)
    extends TransportAction[StatelessPrimaryRelocationAction.Request, ActionResponse.Empty](
      StatelessPrimaryRelocationAction.TYPE.name(), actionFilters, transportService.getTaskManager,
      threadPool.generic()):
  import TransportAspenPrimaryRelocationAction.*

  transportService.registerRequestHandler[StatelessPrimaryRelocationAction.Request](StartAction, threadPool.generic(),
    false, false, (in: StreamInput) => new StatelessPrimaryRelocationAction.Request(in),
    (request, channel, task) => start(task, request, new ChannelActionListener[ActionResponse.Empty](channel)))

  transportService.registerRequestHandler[AspenHandoffRequest](HandoffAction, threadPool.generic(), false, false,
    (in: StreamInput) => AspenHandoffRequest.read(in),
    (request, channel, _) => receiveHandoff(request, new ChannelActionListener[ActionResponse.Empty](channel)))

  /** On the target: asks the source to hand the primary over */
  override protected def doExecute(task: Task, request: StatelessPrimaryRelocationAction.Request,
                                   listener: ActionListener[ActionResponse.Empty]): Unit =
    val recoveryRef = peerRecoveryTargetService.getRecoveryRef(request.recoveryId, request.shardId)
    // Held until the source replies, so the target is not closed under the hand-off
    val done = ActionListener.runBefore(listener, () => recoveryRef.close())
    ActionListener.run(done, (l: ActionListener[ActionResponse.Empty]) =>
      val target = recoveryRef.target()
      val shard = target.indexShard()
      checkAllocation(shard, request.shardId, request.targetAllocationId)
      shard.ensureRecoveryNotCancelled()
      // On a hot node with serve-first off, waits (holding no thread) for the copy to be local before the source is
      // asked to hand off: the source keeps its writer and takes writes meanwhile
      serveFirstWait.beforeServing(shard, l.delegateFailureAndWrap((l2, _: Void) =>
        shard.ensureRecoveryNotCancelled()
        shard.prepareForIndexRecovery()
        transportService.sendChildRequest(target.sourceNode(), StartAction, request, task,
          TransportRequestOptions.EMPTY, new ActionListenerResponseHandler[ActionResponse.Empty](
            l2.map((r: ActionResponse.Empty) =>
              afterStartReply(request.shardId)
              r), (_: StreamInput) => ActionResponse.Empty.INSTANCE, threadPool.generic())))))

  /** On the source: hands the primary over once this node has applied the target's cluster state */
  private def start(task: Task, request: StatelessPrimaryRelocationAction.Request,
                    listener: ActionListener[ActionResponse.Empty]): Unit =
    RecoveryClusterStateDelay.ensureClusterStateVersion[ActionResponse.Empty](request.clusterStateVersion,
      clusterService, threadPool.generic(), threadPool.getThreadContext, listener,
      (l: ActionListener[ActionResponse.Empty]) =>
        val timings = Timings()
        ActionListener.run(reporting(request, timings, l), (ll: ActionListener[ActionResponse.Empty]) =>
          val shard = indicesService.indexServiceSafe(request.shardId.getIndex).getShard(request.shardId.id)
          checkRelocating(shard, request)
          beforeRelocated(request.shardId)
          // Before any operation is blocked: the hand-off's own flush, under the block, then has only what arrives
          // meanwhile left to do. A failure aborts the relocation, the source keeping its writer
          if !skipPreFlush(request.shardId) then
            timed(timings.preFlush = _):
              shard.withEngine[Unit]:
                case primary: AspenPrimaryEngine => primary.prepareForRelocation()
                case other => throw new IllegalStateException(s"${shard.shardId}: cannot relocate a primary whose " +
                  s"engine is ${other.getClass.getName}, not an AspenPrimaryEngine")
          afterPreFlush(request.shardId)
          // Again, as the pre-flush may have run long: `relocated` checks the routing only once it holds every
          // permit, so a relocation cancelled meanwhile would otherwise block the index's writes for nothing
          checkRelocating(shard, request)
          val failed = new AtomicBoolean()
          // `relocated` can still fail after the hand-off succeeded: its last check under the shard's mutex finds the
          // relocation cancelled or the shard closing, puts the source back in primary mode and releases the permits.
          // A swapped source (its store marked) then has a search engine and may have lost write.lock to the target, so
          // it is failed here, before the reply; once only, as the hand-off's own failures already fail it
          val outer = ll.delegateResponse((l2: ActionListener[ActionResponse.Empty], e: Exception) =>
            if AspenHandoffs.isMarked(shard.store()) then
              failOnce(shard, failed, "the primary relocation failed after the engine swap", e)
            l2.onFailure(e))
          timings.relocatedAt = System.nanoTime()
          shard.relocated(request.targetNode.getId, request.targetAllocationId,
            (context: ReplicationTracker.PrimaryContext, handedOff: ActionListener[Void]) =>
              handOff(task, request, shard, failed, timings, context, handedOff),
            outer.map((_: Void) => ActionResponse.Empty.INSTANCE))))

  /** On the source, with every operation permit held: prepares, swaps the engine, then sends the hand-off */
  private def handOff(task: Task, request: StatelessPrimaryRelocationAction.Request, shard: IndexShard,
                      failed: AtomicBoolean, timings: Timings, context: ReplicationTracker.PrimaryContext,
                      listener: ActionListener[Void]): Unit =
    timings.permitWait = System.nanoTime() - timings.relocatedAt
    // Before the swap: a failure here aborts the relocation, and the source keeps its writer
    beforePrepareForHandoff(request.shardId)
    timed(timings.handoffFlush = _):
      shard.withEngine[Unit]:
        case primary: AspenPrimaryEngine => primary.prepareForHandoff()
        case other => throw new IllegalStateException(s"${shard.shardId}: cannot hand off a primary whose engine is " +
          s"${other.getClass.getName}, not an AspenPrimaryEngine")
    // From the mark on, the source may have released write.lock: any failure fails the shard before `relocated` hears
    val failing = new ActionListener[Void]:
      override def onResponse(v: Void): Unit = listener.onResponse(v)
      override def onFailure(e: Exception): Unit =
        failOnce(shard, failed, "the primary hand-off failed after the engine swap", e)
        listener.onFailure(e)
    try
      val store = shard.store()
      timed(timings.swap = _):
        AspenHandoffs.mark(store)
        shard.resetEngine(_ => ())
        AspenHandoffs.confirmReleased(store)
      beforeHandoff(request.shardId)
      val handoff = AspenHandoffRequest(request.recoveryId, request.shardId,
        targetInSync(context, shard.routingEntry().allocationId().getId, request.targetAllocationId),
        clonedLeases(shard, request.targetNode.getId))
      log.debug("{}: handing the primary off to {}", request.shardId, request.targetNode.descriptionWithoutAttributes)
      // Bounded: the source's writes are frozen until the reply, so a target that is connected but never answers
      // must not hold them for good. A timeout fails the shard as any other failure after the swap
      val timeout =
        clusterService.getClusterSettings.get(RecoverySettings.INDICES_RECOVERY_INTERNAL_ACTION_TIMEOUT_SETTING)
      val sent = System.nanoTime()
      val replied = ActionListener.runBefore(failing, () => timings.reply = System.nanoTime() - sent)
      transportService.sendChildRequest(request.targetNode, HandoffAction, handoff, task,
        TransportRequestOptions.timeout(timeout), new ActionListenerResponseHandler[ActionResponse.Empty](
          replied.map((_: ActionResponse.Empty) =>
            afterHandoffReply(request.shardId)
            (null: Void)), (_: StreamInput) => ActionResponse.Empty.INSTANCE,
          threadPool.generic()))
    catch case e: Exception => failing.onFailure(e)

  /** On the target: opens the handed-over primary and activates its context */
  private def receiveHandoff(request: AspenHandoffRequest, listener: ActionListener[ActionResponse.Empty]): Unit =
    ActionListener.run(listener, (l: ActionListener[ActionResponse.Empty]) =>
      onHandoffReceived(request.shardId)
      val recoveryRef = peerRecoveryTargetService.getRecoveryRef(request.recoveryId, request.shardId)
      val done = ActionListener.runBefore(l, () => recoveryRef.close())
      ActionListener.run(done, (d: ActionListener[ActionResponse.Empty]) =>
        val target = recoveryRef.target()
        val shard = target.indexShard()
        shard.ensureRecoveryNotCancelled()
        shard.preRecovery(new ThreadedActionListener[Void](threadPool.generic(), d.map((_: Void) =>
          shard.ensureRecoveryNotCancelled()
          shard.updateRetentionLeasesOnReplica(request.retentionLeases)
          // Nothing to copy or verify: on to the translog stage, at which the engine opens, finding nothing to replay
          val state = target.state()
          state.setStage(RecoveryState.Stage.VERIFY_INDEX)
          state.setStage(RecoveryState.Stage.TRANSLOG)
          beforeTargetOpen(request.shardId)
          shard.openEngineAndSkipTranslogRecovery()
          state.getIndex.setFileDetailsComplete()
          state.setStage(RecoveryState.Stage.FINALIZE)
          shard.activateWithPrimaryContext(request.primaryContext)
          afterTargetActivated(request.shardId)
          ActionResponse.Empty.INSTANCE)))))

object TransportAspenPrimaryRelocationAction:
  /** Handled on the source: hand the primary over to the request's target */
  val StartAction = "internal:index/shard/recovery/aspen_primary_relocation/start"

  /** Handled on the target: the source has released the primary; open it with the given context */
  val HandoffAction = "internal:index/shard/recovery/aspen_primary_relocation/handoff"

  // Hooks are JVM-wide, and suites run in parallel in one JVM: each gets the shard, so a test acts on its own only

  /** Tests: runs on the source as a start request is accepted, before `IndexShard.relocated`; an exception aborts the
    * relocation before anything was blocked or released
    */
  @volatile private[elasticsearch] var beforeRelocated: ShardId => Unit = _ => ()

  /** Tests (measurement only): whether the source skips the pre-flush for the shard, as before it existed */
  @volatile private[elasticsearch] var skipPreFlush: ShardId => Boolean = _ => false

  /** Tests: the durations of a relocation's phases on the source, once its outcome is known */
  @volatile private[elasticsearch] var onTimings: (ShardId, HandoffTimings) => Unit = (_, _) => ()

  /** Tests: runs on the source after the pre-flush, before `IndexShard.relocated`; an exception aborts the relocation
    * before anything was blocked or released
    */
  @volatile private[elasticsearch] var afterPreFlush: ShardId => Unit = _ => ()

  /** Tests: runs on the source with every operation permit held, before `prepareForHandoff`; an exception aborts the
    * relocation before the swap
    */
  @volatile private[elasticsearch] var beforePrepareForHandoff: ShardId => Unit = _ => ()

  /** Tests: runs on the source once the release is confirmed, before the hand-off is sent; an exception fails the
    * hand-off after the swap
    */
  @volatile private[elasticsearch] var beforeHandoff: ShardId => Unit = _ => ()

  /** Tests: runs on the source once the target's reply arrives, before the hand-off's listener completes; an
    * exception fails the hand-off after the swap
    */
  @volatile private[elasticsearch] var afterHandoffReply: ShardId => Unit = _ => ()

  /** Tests: runs on the target as a hand-off request arrives; an exception fails it */
  @volatile private[elasticsearch] var onHandoffReceived: ShardId => Unit = _ => ()

  /** Tests: runs on the target before it opens the handed-over engine; an exception fails the hand-off */
  @volatile private[elasticsearch] var beforeTargetOpen: ShardId => Unit = _ => ()

  /** Tests: runs on the target once its engine is open and the primary context active, before it replies; an exception
    * fails the reply
    */
  @volatile private[elasticsearch] var afterTargetActivated: ShardId => Unit = _ => ()

  /** Tests: runs on the target once the source's reply to its start request arrives, before the recovery completes.
    * Holding it holds the window in which the source has handed off but the cluster state still routes to it as the
    * started primary (the target reports itself started only once its recovery is done); an exception fails the
    * recovery
    */
  @volatile private[elasticsearch] var afterStartReply: ShardId => Unit = _ => ()

  private val log = LogManager.getLogger(classOf[TransportAspenPrimaryRelocationAction])

  /** The durations of a primary relocation's phases on its source, in nanoseconds, -1 for a phase not reached:
    * @param preFlush `prepareForRelocation`, before anything is blocked
    * @param permitWait from calling `IndexShard.relocated` until it holds every operation permit (or, if it fails
    *   before, until the relocation ends)
    * @param handoffFlush `prepareForHandoff`, every permit held
    * @param swap from marking the store to confirming `write.lock` released
    * @param reply from sending the hand-off to the target's reply
    */
  final case class HandoffTimings(preFlush: Long, permitWait: Long, handoffFlush: Long, swap: Long, reply: Long):
    /** How long the index's writes were held: from `relocated` blocking new operations to the target's reply */
    def pause: Long = Seq(permitWait, handoffFlush, swap, reply).filter(_ >= 0).sum

  /** One relocation's phase durations as they are measured; see `HandoffTimings` */
  private final class Timings:
    @volatile var preFlush, permitWait, handoffFlush, swap, reply = -1L
    /** When `relocated` was called; 0 until it is */
    @volatile var relocatedAt = 0L

    /** The durations; a `relocated` that failed before it held every permit waited until now */
    def result: HandoffTimings =
      val waited =
        if permitWait < 0 && relocatedAt != 0 then System.nanoTime() - relocatedAt
        else permitWait
      HandoffTimings(preFlush, waited, handoffFlush, swap, reply)

  /** Runs `body`, recording its duration in nanoseconds whether it returns or throws */
  private[elasticsearch] def timed[T](record: Long => Unit)(body: => T): T =
    val started = System.nanoTime()
    try body
    finally record(System.nanoTime() - started)

  /** `listener`, logging the relocation's phase durations (debug) and handing them to `onTimings` as it completes. The
    * report never keeps the listener from completing: its own failure is logged
    */
  private def reporting(request: StatelessPrimaryRelocationAction.Request, timings: Timings,
                        listener: ActionListener[ActionResponse.Empty]): ActionListener[ActionResponse.Empty] =
    def report(outcome: String): Unit =
      try
        val t = timings.result
        if log.isDebugEnabled then
          def show(nanos: Long) = if nanos < 0 then "-" else TimeValue.timeValueNanos(nanos).toString
          log.debug("{}: primary relocation to {} {}: pre-flush [{}], permits [{}], hand-off flush [{}], swap [{}], " +
            "reply [{}]", request.shardId, request.targetNode.descriptionWithoutAttributes, outcome, show(t.preFlush),
            show(t.permitWait), show(t.handoffFlush), show(t.swap), show(t.reply))
        onTimings(request.shardId, t)
      catch case e: Exception => log.warn(s"${request.shardId}: reporting the primary relocation's timings failed", e)
    new ActionListener[ActionResponse.Empty]:
      override def onResponse(r: ActionResponse.Empty): Unit =
        report("done")
        listener.onResponse(r)
      override def onFailure(e: Exception): Unit =
        report("failed")
        listener.onFailure(e)

  /** Fails `shard` for `e` unless `failed` says it already was; a failure to fail it is added to `e` */
  private def failOnce(shard: IndexShard, failed: AtomicBoolean, reason: String, e: Exception): Unit =
    if failed.compareAndSet(false, true) then
      try shard.failShard(reason, e)
      catch case inner: Exception => e.addSuppressed(inner)

  /** Fails unless `shard` is a primary relocating to the request's target node and allocation. The allocation matters
    * too: a relocation cancelled and started again to the same node (the shard's desired node) has a new target
    */
  private def checkRelocating(shard: IndexShard, request: StatelessPrimaryRelocationAction.Request): Unit =
    val routing = shard.routingEntry()
    if !routing.primary || !routing.relocating || routing.relocatingNodeId != request.targetNode.getId ||
      routing.getTargetRelocatingShard.allocationId.getId != request.targetAllocationId
    then
      throw new IllegalStateException(s"${request.shardId}: not a primary relocating to " +
        s"${request.targetNode.descriptionWithoutAttributes} as [${request.targetAllocationId}]: $routing")

  private def checkAllocation(shard: IndexShard, shardId: ShardId, requested: String): Unit =
    val allocationId = shard.routingEntry().allocationId().getId
    if allocationId != requested then
      throw new IllegalStateException(s"$shardId: recovery for allocation [$requested], but the shard's allocation " +
        s"is [$allocationId]")

  /** `context` with the target's checkpoint entry replaced by a copy of the source's own. As `relocated` hands it out,
    * the target's entry is the initializing one (not in sync, no local checkpoint): a peer recovery would mark it in
    * sync from its own phases, which this hand-off skips. The target opens exactly the source's flushed commit, so the
    * source's state is the target's
    */
  private def targetInSync(context: ReplicationTracker.PrimaryContext, sourceAllocationId: String,
                           targetAllocationId: String): ReplicationTracker.PrimaryContext =
    val checkpoints = new java.util.HashMap(context.getCheckpointStates)
    val source = Option(checkpoints.get(sourceAllocationId)).getOrElse(throw new IllegalStateException(
      s"the primary context has no checkpoint state for the source [$sourceAllocationId]: $context"))
    checkpoints.put(targetAllocationId, source.copy())
    new ReplicationTracker.PrimaryContext(context.clusterStateVersion, checkpoints, context.getRoutingTable)

  /** Replaces the target node's peer-recovery retention lease by a clone of the source's, so the target's copy is
    * retained from the source's position, and returns the shard's retention leases, which the primary context does not
    * carry
    */
  private def clonedLeases(shard: IndexShard, targetNodeId: String): RetentionLeases =
    try shard.removePeerRecoveryRetentionLease(targetNodeId, ActionListener.noop())
    catch case _: RetentionLeaseNotFoundException => ()
    shard.cloneLocalPeerRecoveryRetentionLease(targetNodeId, ActionListener.noop())
    shard.getRetentionLeases

/** The hand-off of a primary from its relocation source to its target: the recovery it completes, the primary context
  * and the retention leases
  */
final class AspenHandoffRequest(val recoveryId: Long, val shardId: ShardId,
                                val primaryContext: ReplicationTracker.PrimaryContext,
                                val retentionLeases: RetentionLeases) extends AbstractTransportRequest:
  override def writeTo(out: StreamOutput): Unit =
    super.writeTo(out)
    out.writeVLong(recoveryId)
    shardId.writeTo(out)
    primaryContext.writeTo(out)
    retentionLeases.writeTo(out)

  override def toString: String = s"AspenHandoffRequest{shardId=$shardId, recoveryId=$recoveryId}"

object AspenHandoffRequest:
  def read(in: StreamInput): AspenHandoffRequest =
    // AbstractTransportRequest's own fields first, as its stream constructor reads them
    val parent = TaskId.readFromStream(in)
    val request = new AspenHandoffRequest(in.readVLong(), new ShardId(in), new ReplicationTracker.PrimaryContext(in),
      new RetentionLeases(in))
    request.setParentTask(parent)
    request
