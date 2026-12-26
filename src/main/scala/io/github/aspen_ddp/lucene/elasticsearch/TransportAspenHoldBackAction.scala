package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.{ActionListener, ActionListenerResponseHandler, ActionRequest,
  ActionRequestValidationException, ActionResponse, ActionType, NoShardAvailableActionException}
import org.elasticsearch.action.support.{ActionFilters, ChannelActionListener, TransportAction}
import org.elasticsearch.cluster.service.ClusterService
import org.elasticsearch.common.io.stream.{StreamInput, StreamOutput}
import org.elasticsearch.common.util.concurrent.EsExecutors
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.shard.{IndexShard, ShardId}
import org.elasticsearch.indices.IndicesService
import org.elasticsearch.injection.guice.Inject
import org.elasticsearch.logging.LogManager
import org.elasticsearch.tasks.{Task, TaskId}
import org.elasticsearch.threadpool.ThreadPool
import org.elasticsearch.transport.{TransportChannel, TransportRequestOptions, TransportResponseHandler,
  TransportService}

import scala.concurrent.duration.*

/** A primary's ask to its shard's search copy `allocationId` to be held back while the primary skips scheduled
  * refreshes. The same request is executed on the primary's node, whose id is `primaryNode`, and sent on to the copy's
  */
final class AspenHoldBackRequest(val shardId: ShardId, val allocationId: String, val primaryNode: String)
    extends ActionRequest:

  private def this(parent: TaskId, shardId: ShardId, allocationId: String, primaryNode: String) =
    this(shardId, allocationId, primaryNode)
    setParentTask(parent)

  /** As sent: `ActionRequest`'s own fields (the parent task), then this request's */
  def this(in: StreamInput) = this(TaskId.readFromStream(in), new ShardId(in), in.readString(), in.readString())

  override def writeTo(out: StreamOutput): Unit =
    super.writeTo(out)
    shardId.writeTo(out)
    out.writeString(allocationId)
    out.writeString(primaryNode)

  override def validate(): ActionRequestValidationException = null

  override def toString: String = s"AspenHoldBackRequest[$shardId, copy $allocationId, primary on $primaryNode]"

/** The copy's answer: whether it consents, then, if not, in how many nanoseconds it may be asked again */
final class AspenHoldBackResponse(val answer: HoldBackAnswer) extends ActionResponse:
  def this(in: StreamInput) =
    this(if in.readBoolean() then HoldBackAnswer.Consent else HoldBackAnswer.Refuse(in.readVLong().nanos))

  override def writeTo(out: StreamOutput): Unit = answer match
    case HoldBackAnswer.Consent =>
      out.writeBoolean(true)
    case HoldBackAnswer.Refuse(askAgainIn) =>
      out.writeBoolean(false)
      out.writeVLong(askAgainIn.toNanos)

/** Asks a shard's search copy to be held back, so that its primary may skip scheduled refreshes while nobody searches
  * any copy (`AspenPrimaryEngine.allowSearchIdleOptimization`, whose engine's `AspenHoldBack` calls this through the
  * node client).
  *
  * On the primary's node it first refuses, sending nothing, while the primary's own copy is not search-idle, until it
  * could be: the engine cannot see that, a searched primary refreshes anyway, and holding its replicas would only slow
  * their next search. Then it sends one node-level request (`NodeName`) to the node the applied cluster state assigns
  * the copy to, waiting up to `Timeout`. It never waits on the calling thread, a scheduled refresh's. A copy no longer
  * assigned, a failed send and a timeout fail the action, which its caller takes as a refusal.
  *
  * On the copy's node, on the refresh pool, an ask from a node other than the active primary's in the cluster state
  * applied there is refused: a relocation's target may ask before that node has applied its start, and the copy's wake
  * would still go to the source, whose node, if it runs an older plugin, answers in a way that ends the hold
  * (`TransportAspenWakeAction.isUnknown`) while the target counts the consent.
  *
  * Then a copy that is being searched, or read by non-realtime gets (`AspenSearchEngine.untilUnread`), refuses until it
  * could be neither, and is not marked held. Any other marks its engine held (`AspenSearchEngine.holdBack`), so that
  * Elasticsearch's scheduled refresh, run next, finds a refresh needed, skips it, and records it pending: what makes
  * the copy's next search wait, and `can_match` not skip the shard. It consents only if the refresh is then pending,
  * the shard is still neither searched nor read, and no wake has begun since the mark. Anything else refuses, a failure
  * included (logged at debug): the primary must never count the consent of a copy that is not held, while a held copy
  * it does not count costs one unneeded wake. Named in `internal:`, for the reason `TransportAspenPublishedAction`
  * gives
  */
final class TransportAspenHoldBackAction @Inject() (transportService: TransportService, actionFilters: ActionFilters,
                                                    clusterService: ClusterService, indicesService: IndicesService)
    extends TransportAction[AspenHoldBackRequest, AspenHoldBackResponse](TransportAspenHoldBackAction.Name,
      actionFilters, transportService.getTaskManager, EsExecutors.DIRECT_EXECUTOR_SERVICE):
  import TransportAspenHoldBackAction.{log, refuse, untilIdle, untilUnused}

  transportService.registerRequestHandler(TransportAspenHoldBackAction.NodeName,
    transportService.getThreadPool.executor(ThreadPool.Names.REFRESH), (in: StreamInput) => AspenHoldBackRequest(in),
    (request: AspenHoldBackRequest, channel: TransportChannel, _: Task) =>
      val answering = new ChannelActionListener[AspenHoldBackResponse](channel).delegateResponse: (l, e) =>
        log.debug(s"${request.shardId}: holding back copy ${request.allocationId} failed", e)
        l.onResponse(refuse(Duration.Zero))
      ActionListener.run(answering, (l: ActionListener[AspenHoldBackResponse]) => holdBack(request, l)))

  override protected def doExecute(task: Task, request: AspenHoldBackRequest,
                                   listener: ActionListener[AspenHoldBackResponse]): Unit =
    ActionListener.run(listener, (l: ActionListener[AspenHoldBackResponse]) =>
      val shardId = request.shardId
      if TransportAspenHoldBackAction.failing.contains(shardId.getIndexName) then
        throw new IllegalStateException(s"simulated failure to ask a copy of $shardId")
      untilIdle(shardOf(shardId)) match
        case Some(wait) => l.onResponse(refuse(wait))
        case None =>
          val state = clusterService.state()
          val node =
            for
              copies <- AspenSearchCopies.assigned(state, shardId)
              copy <- copies.find(_.allocationId.getId == request.allocationId)
              node <- Option(state.nodes().get(copy.currentNodeId))
            yield node
          transportService.sendRequest(
            node.getOrElse(throw new NoShardAvailableActionException(shardId,
              s"no assigned search copy ${request.allocationId}")),
            TransportAspenHoldBackAction.NodeName, request,
            TransportRequestOptions.timeout(TransportAspenHoldBackAction.Timeout),
            new ActionListenerResponseHandler[AspenHoldBackResponse](l, in => new AspenHoldBackResponse(in),
              TransportResponseHandler.TRANSPORT_WORKER)))

  /** This node's copy of `shardId`; fails if there is none */
  private def shardOf(shardId: ShardId): IndexShard =
    indicesService.indexServiceSafe(shardId.getIndex).getShard(shardId.id)

  /** Holds back this node's copy of the shard, which must be the one asked, by the node its wake would go to, and
    * answers whether it consents. A failure, thrown or given to `listener`, is a refusal
    */
  private def holdBack(request: AspenHoldBackRequest, listener: ActionListener[AspenHoldBackResponse]): Unit =
    val shard = shardOf(request.shardId)
    // Read before the engine is marked held, so a later wake goes to this primary's node or a later one's
    val fromPrimary = AspenPrimaries.activeNode(clusterService.state(), request.shardId)
      .exists(_.getId == request.primaryNode)
    val engine =
      if !fromPrimary || shard.routingEntry.allocationId.getId != request.allocationId then None
      else
        // Not waiting on the refresh pool for an engine reset
        shard.tryWithEngineOrNull[Option[AspenSearchEngine]]:
          case e: AspenSearchEngine => Some(e)
          case _ => None
    engine match
      case None => listener.onResponse(refuse(Duration.Zero))
      case Some(e) =>
        untilUnused(shard, e) match
          case Some(wait) => listener.onResponse(refuse(wait))
          case None =>
            e.holdBack(request.allocationId) match
              case None => listener.onResponse(refuse(Duration.Zero))
              case Some(ticket) =>
                shard.scheduledRefresh(listener.map: _ =>
                  if shard.hasRefreshPending && untilUnused(shard, e).isEmpty && e.holdConfirmed(ticket) then
                    new AspenHoldBackResponse(HoldBackAnswer.Consent)
                  else
                    refuse(Duration.Zero))

object TransportAspenHoldBackAction:
  val Name = "internal:aspen/hold_back"

  val TYPE: ActionType[AspenHoldBackResponse] = new ActionType[AspenHoldBackResponse](Name)

  /** The node-level request, sent to the copy's node */
  val NodeName: String = Name + "[n]"

  /** The longest a copy's answer is waited for: it is not asked again meanwhile */
  val Timeout: TimeValue = TimeValue.timeValueSeconds(10)

  /** Tests: names of indices whose asks fail on the primary's node */
  val failing: java.util.Set[String] = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

  private val log = LogManager.getLogger(classOf[TransportAspenHoldBackAction])

  private def refuse(askAgainIn: FiniteDuration): AspenHoldBackResponse =
    new AspenHoldBackResponse(HoldBackAnswer.Refuse(askAgainIn))

  /** In how long `shard` could be search-idle, if nothing searches it until then; `None` if it is now */
  private def untilIdle(shard: IndexShard): Option[FiniteDuration] =
    if shard.isSearchIdle then None
    else Some((shard.indexSettings.getSearchIdleAfter.millis - shard.searchIdleTime).max(0L).millis)

  /** In how long the replica `shard`, whose engine is `engine`, could be neither searched nor read by gets, if nothing
    * reads it until then: the longer of the two; `None` if it is neither now
    */
  private def untilUnused(shard: IndexShard, engine: AspenSearchEngine): Option[FiniteDuration] =
    (untilIdle(shard) ++ engine.untilUnread).maxOption
