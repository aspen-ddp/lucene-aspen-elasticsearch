package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.{ActionListener, ActionListenerResponseHandler, ActionRequest,
  ActionRequestValidationException, ActionResponse, ActionType, NoShardAvailableActionException}
import org.elasticsearch.action.support.{ActionFilters, ChannelActionListener, TransportAction}
import org.elasticsearch.cluster.service.ClusterService
import org.elasticsearch.common.io.stream.{StreamInput, StreamOutput}
import org.elasticsearch.common.util.concurrent.EsExecutors
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.engine.Engine
import org.elasticsearch.index.shard.{IndexShardState, ShardId, ShardNotInPrimaryModeException}
import org.elasticsearch.indices.IndicesService
import org.elasticsearch.injection.guice.Inject
import org.elasticsearch.tasks.{Task, TaskId}
import org.elasticsearch.threadpool.ThreadPool
import org.elasticsearch.transport.{TransportChannel, TransportRequestOptions, TransportResponseHandler,
  TransportService}

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/** Asks for `shardId`'s primary to be flushed */
final class AspenFlushRequest(val shardId: ShardId) extends ActionRequest:

  private def this(parent: TaskId, shardId: ShardId) =
    this(shardId)
    setParentTask(parent)

  /** As sent: `ActionRequest`'s own fields (the parent task), then the shard */
  def this(in: StreamInput) = this(TaskId.readFromStream(in), new ShardId(in))

  override def writeTo(out: StreamOutput): Unit =
    super.writeTo(out)
    shardId.writeTo(out)

  override def validate(): ActionRequestValidationException = null

  override def toString: String = s"AspenFlushRequest[$shardId]"

/** The generation of the primary's last commit after the flush */
final class AspenFlushResponse(val generation: Long) extends ActionResponse:
  def this(in: StreamInput) = this(in.readVLong())

  override def writeTo(out: StreamOutput): Unit = out.writeVLong(generation)

/** Flushes a shard's primary for a search replica that must give a commit holding everything acknowledged so far
  * (`AspenSearchEngine.acquireLastIndexCommit`): a shrink may copy a source shard from a replica, whose newest commit
  * misses the operations only the primary's translog holds.
  *
  * On the node that calls it, it finds the primary in the applied cluster state and sends one node-level request
  * (`NodeName`) to its node, waiting up to `AspenSearchEngine.FlushFirstTimeout`. There, on the flush pool, a flush
  * runs (after any in progress, which may have begun too early), and the reply is the generation of the primary's
  * last commit, by which the replica knows that commit when it sees it: Elasticsearch's own shard flush does not tell
  * it. A node whose copy is not the started primary, or has handed the shard off, refuses: its commit may be old.
  * Every failure reaches the caller, who may ask again. Named in `internal:`, as the plugin's other action is
  */
final class TransportAspenFlushAction @Inject() (transportService: TransportService, actionFilters: ActionFilters,
                                                 clusterService: ClusterService, indicesService: IndicesService)
    extends TransportAction[AspenFlushRequest, AspenFlushResponse](TransportAspenFlushAction.Name, actionFilters,
      transportService.getTaskManager, EsExecutors.DIRECT_EXECUTOR_SERVICE):

  transportService.registerRequestHandler(TransportAspenFlushAction.NodeName,
    transportService.getThreadPool.executor(ThreadPool.Names.FLUSH), (in: StreamInput) => new AspenFlushRequest(in),
    (request: AspenFlushRequest, channel: TransportChannel, _: Task) =>
      ActionListener.run(new ChannelActionListener[AspenFlushResponse](channel),
        (l: ActionListener[AspenFlushResponse]) => flush(request.shardId, l)))

  override protected def doExecute(task: Task, request: AspenFlushRequest,
                                   listener: ActionListener[AspenFlushResponse]): Unit =
    ActionListener.run(listener, (l: ActionListener[AspenFlushResponse]) =>
      val shardId = request.shardId
      TransportAspenFlushAction.failIfAsked(shardId.getIndexName)
      val state = clusterService.state()
      val routing = state.globalRoutingTable().indexRouting(state.metadata(), shardId.getIndex)
      val node =
        for
          table <- if routing.isPresent then Some(routing.get) else None
          shard <- Option(table.shard(shardId.id))
          primary <- Option(shard.primaryShard) if primary.active
          node <- Option(state.nodes().get(primary.currentNodeId))
        yield node
      transportService.sendRequest(
        node.getOrElse(throw new NoShardAvailableActionException(shardId, "no active primary to flush")),
        TransportAspenFlushAction.NodeName, request,
        TransportRequestOptions.timeout(TimeValue.timeValueMillis(AspenSearchEngine.FlushFirstTimeout.toMillis)),
        new ActionListenerResponseHandler[AspenFlushResponse](l, in => new AspenFlushResponse(in),
          TransportResponseHandler.TRANSPORT_WORKER)))

  /** Flushes this node's copy of `shardId`, which must be its started primary */
  private def flush(shardId: ShardId, listener: ActionListener[AspenFlushResponse]): Unit =
    val shard = indicesService.indexServiceSafe(shardId.getIndex).getShard(shardId.id)
    val engine = shard.tryWithEngineOrNull[Option[AspenPrimaryEngine]]:
      case e: AspenPrimaryEngine if shard.routingEntry.primary && shard.state == IndexShardState.STARTED => Some(e)
      case _ => None
    engine match
      case None =>
        throw new ShardNotInPrimaryModeException(shardId, shard.state)
      case Some(primary) =>
        TransportAspenFlushAction.beforeFlush(shardId)
        // This engine, not the shard's: a hand-off may have swapped it since, and then it is closed and refuses
        primary.flush(false, true,
          listener.map((_: Engine.FlushResult) =>
            new AspenFlushResponse(primary.getLastCommittedSegmentInfos.getGeneration)))

object TransportAspenFlushAction:
  val Name = "internal:aspen/flush"

  val TYPE: ActionType[AspenFlushResponse] = new ActionType[AspenFlushResponse](Name)

  /** The node-level request, sent to the primary's node */
  val NodeName: String = Name + "[n]"

  /** Tests: runs on the primary's node between the check of its engine and the flush */
  @volatile private[elasticsearch] var beforeFlush: ShardId => Unit = _ => ()

  private val failures = new ConcurrentHashMap[String, AtomicInteger]()

  /** Tests: fails the next `times` calls for shards of `index`, wherever they are made */
  private[elasticsearch] def failNext(index: String, times: Int): Unit =
    failures.put(index, new AtomicInteger(times)): Unit

  private def failIfAsked(index: String): Unit =
    val left = failures.get(index)
    if left != null && left.getAndDecrement() > 0 then
      throw new IllegalStateException(s"simulated failure to flush $index")
