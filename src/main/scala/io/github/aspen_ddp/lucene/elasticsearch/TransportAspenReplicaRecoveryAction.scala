package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.{ActionListener, ActionResponse}
import org.elasticsearch.action.support.{ActionFilters, ContextPreservingActionListener, ThreadedActionListener,
  TransportAction}
import org.elasticsearch.client.internal.node.NodeClient
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.shard.IndexShard
import org.elasticsearch.indices.recovery.{PeerRecoveryTargetService, RecoveryState}
import org.elasticsearch.indices.recovery.StatelessUnpromotableRelocationAction
import org.elasticsearch.injection.guice.Inject
import org.elasticsearch.logging.LogManager
import org.elasticsearch.tasks.Task
import org.elasticsearch.threadpool.ThreadPool
import org.elasticsearch.transport.TransportService

import scala.util.control.NonFatal

/** Recovers a search replica of an Aspen index (a copy not promotable to primary, `AspenRoleStrategy`) by opening its
  * engine, which reads the primary's Aspen index in place: Elasticsearch's peer recovery runs this action, on the
  * target node, for every unpromotable copy, a first recovery and a relocation alike. It copies nothing and never
  * contacts the source node, and it never reaches `RecoveryTarget`'s file-based bootstrap, which would create an empty
  * translog and take `write.lock`, fencing the primary.
  *
  * On the generic pool, holding the recovery: checks the request is for the shard's current allocation, wakes the
  * shard's primary (`wakePrimary`, holding no thread), which may have writes it has not published, on a hot node
  * with serve-first off waits for the copy to be local (`AspenServeFirstWait`, holding no thread), then runs the
  * shard's pre-recovery listeners, moves the recovery to its translog stage, opens the engine (`AspenSearchEngine`,
  * showing the newest point in Aspen; a failure fails the recovery, and Elasticsearch retries the allocation) and lets
  * waiters on the engine go on, checking between steps that the recovery was not cancelled. Peer recovery then marks it
  * done (post-recovery, the shard started).
  *
  * The wake comes first because nothing would make this copy's first searches wait: a new engine is not held, and its
  * shard has no refresh pending. It precedes the wait for the local copy too, which is then a copy of the fresh point;
  * from the wake on, the primary refreshes on schedule, as this copy has not consented to being held back. A wake that
  * fails, or takes over `WakeTimeout`, does not fail the recovery: the engine then starts held
  * (`AspenSearchEngine.holdBack`), so the shard's first scheduled refresh wakes the primary, or records a refresh
  * pending that the next search wakes it for. A primary on an older plugin, which does not know the wake, never idles
  * while it has search copies: the engine then does not start held. See
  * docs/superpowers/specs/2026-12-25-group-wide-search-idling-design.md
  */
final class TransportAspenReplicaRecoveryAction @Inject() (transportService: TransportService,
                                                           actionFilters: ActionFilters,
                                                           peerRecoveryTargetService: PeerRecoveryTargetService,
                                                           serveFirstWait: AspenServeFirstWait,
                                                           client: NodeClient,
                                                           threadPool: ThreadPool)
    extends TransportAction[StatelessUnpromotableRelocationAction.Request, ActionResponse.Empty](
      StatelessUnpromotableRelocationAction.TYPE.name(), actionFilters, transportService.getTaskManager,
      threadPool.generic()):
  import TransportAspenReplicaRecoveryAction.{log, WakeTimeout}

  override protected def doExecute(task: Task, request: StatelessUnpromotableRelocationAction.Request,
                                   listener: ActionListener[ActionResponse.Empty]): Unit =
    val recoveryRef = peerRecoveryTargetService.getRecoveryRef(request.getRecoveryId, request.getShardId)
    // Held until the recovery's steps are done, so the target is not closed under them
    val done = ActionListener.runBefore(listener, () => recoveryRef.close())
    ActionListener.run(done, (l: ActionListener[ActionResponse.Empty]) =>
      val target = recoveryRef.target()
      val shard = target.indexShard()
      val allocationId = shard.routingEntry().allocationId().getId
      if allocationId != request.getTargetAllocationId then
        throw new IllegalStateException(s"${request.getShardId}: recovery for allocation " +
          s"[${request.getTargetAllocationId}], but the shard's allocation is [$allocationId]")
      shard.ensureRecoveryNotCancelled()
      wakePrimary(shard, allocationId, l.delegateFailureAndWrap((l1, fresh: Boolean) =>
        shard.ensureRecoveryNotCancelled()
        // On a hot node with serve-first off, first waits (holding no thread) for the copy to be local
        serveFirstWait.beforeServing(shard, l1.delegateFailureAndWrap((l2, _: Void) =>
          shard.ensureRecoveryNotCancelled()
          shard.preRecovery(new ThreadedActionListener[Void](threadPool.generic(), l2.map((_: Void) =>
            shard.ensureRecoveryNotCancelled()
            shard.prepareForIndexRecovery()
            // Nothing to copy or verify: on to the translog stage, at which the engine opens
            val state = target.state()
            state.setStage(RecoveryState.Stage.VERIFY_INDEX)
            state.setStage(RecoveryState.Stage.TRANSLOG)
            shard.openEngineAndSkipTranslogRecovery()
            if !fresh then holdBack(shard, allocationId)
            state.getIndex.setFileDetailsComplete()
            state.setStage(RecoveryState.Stage.FINALIZE)
            shard.notifyEngineOpenedForUnpromotableRecovery()
            shard.ensureRecoveryNotCancelled()
            ActionResponse.Empty.INSTANCE))))))))

  /** Wakes `shard`'s primary for this copy, `allocationId` (`TransportAspenWakeAction`), so that it publishes what it
    * held back while nobody searched, waiting up to `WakeTimeout` but holding no thread. Completes `listener` on the
    * generic pool, in the caller's context, with whether what is published is fresh: false if the wake failed (logged
    * at debug), which is never a failure of `listener`; but true if it failed because the primary's node runs an older
    * plugin (`TransportAspenWakeAction.isUnknown`), whose primary holds nothing back. True at once for an index with an
    * explicit refresh interval, whose primary refreshes on schedule even when idle. A closed index's copy sends a wake
    * too, which its primary's node refuses at once, having no `AspenPrimaryEngine`: false, and there is nothing to hold
    * back
    */
  private def wakePrimary(shard: IndexShard, allocationId: String, listener: ActionListener[Boolean]): Unit =
    if shard.indexSettings.isExplicitRefresh then
      listener.onResponse(true)
    else
      val resumed = ContextPreservingActionListener.wrapPreservingContext(
        new ThreadedActionListener[Boolean](threadPool.generic(), listener), threadPool.getThreadContext)
      // Once: a call that throws may have completed it already
      val woken = ActionListener.notifyOnce(
        resumed.map((_: AspenWakeResponse) => true).delegateResponse: (_, e) =>
          log.debug(s"${shard.shardId}: waking the primary before recovering copy $allocationId failed", e)
          resumed.onResponse(TransportAspenWakeAction.isUnknown(e)))
      try
        AspenPlugin.executeAsNode(client, threadPool.getThreadContext, TransportAspenWakeAction.TYPE,
          new AspenWakeRequest(shard.shardId, allocationId, WakeTimeout), woken)
      catch
        case NonFatal(e) => woken.onFailure(new IllegalStateException("the wake could not be sent", e))

  /** Marks the engine just opened held, its primary not woken. An engine of another kind (a closed index's) is left */
  private def holdBack(shard: IndexShard, allocationId: String): Unit =
    shard.tryWithEngineOrNull[Unit]:
      case e: AspenSearchEngine => e.holdBack(allocationId): Unit
      case _ => ()

object TransportAspenReplicaRecoveryAction:
  /** The longest a recovery waits for its primary to be woken: an unresponsive one must not hold a recovery slot */
  val WakeTimeout: TimeValue = TimeValue.timeValueSeconds(10)

  private val log = LogManager.getLogger(classOf[TransportAspenReplicaRecoveryAction])
