package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.{ActionListener, ActionResponse}
import org.elasticsearch.action.support.{ActionFilters, ThreadedActionListener, TransportAction}
import org.elasticsearch.indices.recovery.{PeerRecoveryTargetService, RecoveryState}
import org.elasticsearch.indices.recovery.StatelessUnpromotableRelocationAction
import org.elasticsearch.injection.guice.Inject
import org.elasticsearch.tasks.Task
import org.elasticsearch.threadpool.ThreadPool
import org.elasticsearch.transport.TransportService

/** Recovers a search replica of an Aspen index (a copy not promotable to primary, `AspenRoleStrategy`) by opening its
  * engine, which reads the primary's Aspen index in place: Elasticsearch's peer recovery runs this action, on the
  * target node, for every unpromotable copy, a first recovery and a relocation alike. It copies nothing and never
  * contacts the source node, and it never reaches `RecoveryTarget`'s file-based bootstrap, which would create an empty
  * translog and take `write.lock`, fencing the primary.
  *
  * On the generic pool, holding the recovery: checks the request is for the shard's current allocation, on a hot node
  * with serve-first off waits for the copy to be local (`AspenServeFirstWait`, holding no thread), then runs the
  * shard's pre-recovery listeners, moves the recovery to its translog stage, opens the engine (`AspenSearchEngine`,
  * showing the newest point in Aspen; a failure fails the recovery, and Elasticsearch retries the allocation) and lets
  * waiters on the engine go on, checking between steps that the recovery was not cancelled. Peer recovery then marks it
  * done (post-recovery, the shard started)
  */
final class TransportAspenReplicaRecoveryAction @Inject() (transportService: TransportService,
                                                           actionFilters: ActionFilters,
                                                           peerRecoveryTargetService: PeerRecoveryTargetService,
                                                           serveFirstWait: AspenServeFirstWait,
                                                           threadPool: ThreadPool)
    extends TransportAction[StatelessUnpromotableRelocationAction.Request, ActionResponse.Empty](
      StatelessUnpromotableRelocationAction.TYPE.name(), actionFilters, transportService.getTaskManager,
      threadPool.generic()):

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
      // On a hot node with serve-first off, first waits (holding no thread) for the copy to be local
      serveFirstWait.beforeServing(shard, l.delegateFailureAndWrap((l2, _: Void) =>
        shard.ensureRecoveryNotCancelled()
        shard.preRecovery(new ThreadedActionListener[Void](threadPool.generic(), l2.map((_: Void) =>
          shard.ensureRecoveryNotCancelled()
          shard.prepareForIndexRecovery()
          // Nothing to copy or verify: on to the translog stage, at which the engine opens
          val state = target.state()
          state.setStage(RecoveryState.Stage.VERIFY_INDEX)
          state.setStage(RecoveryState.Stage.TRANSLOG)
          shard.openEngineAndSkipTranslogRecovery()
          state.getIndex.setFileDetailsComplete()
          state.setStage(RecoveryState.Stage.FINALIZE)
          shard.notifyEngineOpenedForUnpromotableRecovery()
          shard.ensureRecoveryNotCancelled()
          ActionResponse.Empty.INSTANCE))))))
