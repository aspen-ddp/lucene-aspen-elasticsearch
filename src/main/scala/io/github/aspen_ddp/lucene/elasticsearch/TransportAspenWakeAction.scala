package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenPrimaryEngine.PublishedPoint
import org.elasticsearch.ExceptionsHelper
import org.elasticsearch.action.{ActionListener, ActionListenerResponseHandler, ActionRequest,
  ActionRequestValidationException, ActionResponse, ActionType, NoShardAvailableActionException}
import org.elasticsearch.action.support.{ActionFilters, ChannelActionListener, TransportAction}
import org.elasticsearch.cluster.service.ClusterService
import org.elasticsearch.common.io.stream.{StreamInput, StreamOutput}
import org.elasticsearch.common.util.concurrent.EsExecutors
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.shard.{IndexShardState, ShardId, ShardNotInPrimaryModeException}
import org.elasticsearch.indices.IndicesService
import org.elasticsearch.injection.guice.Inject
import org.elasticsearch.tasks.{Task, TaskId}
import org.elasticsearch.threadpool.ThreadPool
import org.elasticsearch.transport.{ActionNotFoundTransportException, TransportChannel, TransportRequestOptions,
  TransportResponseHandler, TransportService}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** Asks for `shardId`'s primary to be woken for its search copy `allocationId`, waiting up to `timeout` for it */
final class AspenWakeRequest(val shardId: ShardId, val allocationId: String, val timeout: TimeValue)
    extends ActionRequest:

  private def this(parent: TaskId, shardId: ShardId, allocationId: String, timeout: TimeValue) =
    this(shardId, allocationId, timeout)
    setParentTask(parent)

  /** As sent: `ActionRequest`'s own fields (the parent task), then this request's */
  def this(in: StreamInput) = this(TaskId.readFromStream(in), new ShardId(in), in.readString(), in.readTimeValue())

  override def writeTo(out: StreamOutput): Unit =
    super.writeTo(out)
    shardId.writeTo(out)
    out.writeString(allocationId)
    out.writeTimeValue(timeout)

  override def validate(): ActionRequestValidationException = null

  override def toString: String = s"AspenWakeRequest[$shardId, copy $allocationId, timeout $timeout]"

/** The primary's newest published point after the wake's refresh, which the copy then shows */
final class AspenWakeResponse(val point: PublishedPoint) extends ActionResponse:
  def this(in: StreamInput) = this(PublishedPoint(in.readVLong(), in.readVLong()))

  override def writeTo(out: StreamOutput): Unit =
    out.writeVLong(point.primaryTerm)
    out.writeVLong(point.version)

/** Wakes a shard's primary for a held search copy that is being searched, or for one being recovered, before its
  * engine opens (`TransportAspenReplicaRecoveryAction`): the primary may be skipping scheduled refreshes on its copies'
  * consent (`TransportAspenHoldBackAction`), so what is published may be old.
  *
  * On the node that calls it, it finds the primary in the applied cluster state and sends one node-level request
  * (`NodeName`) to its node, waiting up to the request's timeout, though never on the calling thread. There, on the
  * refresh pool, `AspenPrimaryEngine.wake` drops the copy's consent, refreshes and publishes, and the reply is the
  * newest published point. A node whose copy is not the started primary, or has handed the shard off, refuses: its
  * point may be old. Every failure, a timeout included, reaches the caller, whose copy stays held and tries again
  * (one being recovered starts held), but for one: a node with an older plugin does not know the action (`isUnknown`),
  * and its primary never idles while it has search copies, so the copy is not held. Named in `internal:`, as the
  * plugin's other actions are
  */
final class TransportAspenWakeAction @Inject() (transportService: TransportService, actionFilters: ActionFilters,
                                                clusterService: ClusterService, indicesService: IndicesService)
    extends TransportAction[AspenWakeRequest, AspenWakeResponse](TransportAspenWakeAction.Name, actionFilters,
      transportService.getTaskManager, EsExecutors.DIRECT_EXECUTOR_SERVICE):

  transportService.registerRequestHandler(TransportAspenWakeAction.NodeName,
    transportService.getThreadPool.executor(ThreadPool.Names.REFRESH), (in: StreamInput) => new AspenWakeRequest(in),
    (request: AspenWakeRequest, channel: TransportChannel, _: Task) =>
      val answering = new ChannelActionListener[AspenWakeResponse](channel)
      val woken = Try:
        if TransportAspenWakeAction.unknown.contains(request.shardId.getIndexName) then
          throw new ActionNotFoundTransportException(TransportAspenWakeAction.NodeName)
        wake(request)
      def answer(): Unit = ActionListener.completeWith(answering, () => woken.get)
      Option(TransportAspenWakeAction.withheld.get(request.shardId.getIndexName)) match
        case None => answer()
        case Some(released) => released.onComplete(_ => answer())(using ExecutionContext.parasitic))

  override protected def doExecute(task: Task, request: AspenWakeRequest,
                                   listener: ActionListener[AspenWakeResponse]): Unit =
    ActionListener.run(listener, (l: ActionListener[AspenWakeResponse]) =>
      val shardId = request.shardId
      if TransportAspenWakeAction.failing.contains(shardId.getIndexName) then
        throw new IllegalStateException(s"simulated failure to wake the primary of $shardId")
      val node = AspenPrimaries.activeNode(clusterService.state(), shardId)
      transportService.sendRequest(
        node.getOrElse(throw new NoShardAvailableActionException(shardId, "no active primary to wake")),
        TransportAspenWakeAction.NodeName, request, TransportRequestOptions.timeout(request.timeout),
        new ActionListenerResponseHandler[AspenWakeResponse](l, in => new AspenWakeResponse(in),
          TransportResponseHandler.TRANSPORT_WORKER)))

  /** Wakes this node's copy of the shard, which must be its started primary */
  private def wake(request: AspenWakeRequest): AspenWakeResponse =
    val shard = indicesService.indexServiceSafe(request.shardId.getIndex).getShard(request.shardId.id)
    val engine = shard.tryWithEngineOrNull[Option[AspenPrimaryEngine]]:
      case e: AspenPrimaryEngine if shard.routingEntry.primary && shard.state == IndexShardState.STARTED => Some(e)
      case _ => None
    // This engine, not the shard's: a hand-off may have swapped it since, and then it is closed and refuses
    val primary = engine.getOrElse(throw new ShardNotInPrimaryModeException(request.shardId, shard.state))
    new AspenWakeResponse(primary.wake(request.allocationId))

object TransportAspenWakeAction:
  val Name = "internal:aspen/wake"

  val TYPE: ActionType[AspenWakeResponse] = new ActionType[AspenWakeResponse](Name)

  /** The node-level request, sent to the primary's node */
  val NodeName: String = Name + "[n]"

  /** The longest a search copy's wake waits for the primary; the copy refuses its primary's asks meanwhile */
  val Timeout: TimeValue = TimeValue.timeValueSeconds(30)

  /** Whether a wake failed with `e` because the primary's node does not know the action, its plugin being older than
    * group-wide idling: its primary then refreshes on schedule while it has search copies, and holds nothing back. `e`
    * may be wrapped, as a remote node's failure is
    */
  def isUnknown(e: Throwable): Boolean =
    ExceptionsHelper.unwrapCause(e).isInstanceOf[ActionNotFoundTransportException]

  /** Tests: names of indices whose wakes fail on the search copy's node */
  val failing: java.util.Set[String] = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

  /** Tests: names of indices whose wakes the primary's node refuses as one running an older plugin does, not
    * knowing the action
    */
  val unknown: java.util.Set[String] = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

  /** Tests: by index name, what the answers of wakes already done on the primary's node wait for, holding no thread */
  val withheld: java.util.Map[String, Future[Unit]] =
    new java.util.concurrent.ConcurrentHashMap[String, Future[Unit]]()
