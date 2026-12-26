package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.{ActionListener, ActionRequest, ActionRequestValidationException, ActionResponse,
  ActionType}
import org.elasticsearch.action.support.{ActionFilters, RefCountingRunnable, TransportAction}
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

import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/** An announcement that a shard's primary published a point to Aspen: its primary term and its `SegmentInfos` version.
  * The same request is executed on the primary's node and sent on to each node holding a search copy of the shard
  */
final class AspenPublishedRequest(val shardId: ShardId, val primaryTerm: Long, val version: Long)
    extends ActionRequest:

  private def this(parent: TaskId, shardId: ShardId, primaryTerm: Long, version: Long) =
    this(shardId, primaryTerm, version)
    setParentTask(parent)

  /** As sent: `ActionRequest`'s own fields (the parent task), then this request's */
  def this(in: StreamInput) =
    this(TaskId.readFromStream(in), new ShardId(in), in.readVLong(), in.readVLong())

  override def writeTo(out: StreamOutput): Unit =
    super.writeTo(out)
    shardId.writeTo(out)
    out.writeVLong(primaryTerm)
    out.writeVLong(version)

  override def validate(): ActionRequestValidationException = null

  override def toString: String = s"AspenPublishedRequest[$shardId, term $primaryTerm, version $version]"

/** Pushes a primary's published points to its search replicas, so they poll Aspen when there is something new rather
  * than at every scheduled refresh (see `AspenSearchEngine.announced`).
  *
  * On the primary's node (`AspenEngineFactory`'s `send`, through the node client, after each publish while the shard
  * has a search copy) it reads the applied cluster state, and sends one node-level request (`NodeName`) to each node
  * holding an assigned search copy of the shard (`assignedUnpromotableShards`: started or initializing, a relocating
  * copy's target included). It responds once every send has ended, by its (empty) reply, a failure or `SendTimeout`, so
  * the engine's announcer (`AspenAnnouncer`, one announcement in flight) sends to a slow replica no faster than it
  * answers; with no such node it responds at once. A failed send is logged at debug and fails nothing. A lost
  * announcement leaves a replica behind until the next one, or its fallback poll
  * (`index.aspen.replica_fallback_poll_interval`). Named in `internal:`, as Elasticsearch's own node-internal actions
  * are: under Elasticsearch security the system context it runs in is granted `internal:*`, and its request is not an
  * `IndicesRequest`, which an `indices:` action may need.
  *
  * On a replica's node, on the refresh pool, the handler gives the announcement to the shard's `AspenSearchEngine`. If
  * it is not shown yet, a searched replica queues a refresh (`refreshForAnnouncement`), and a search-idle one runs
  * Elasticsearch's scheduled refresh, which skips the refresh and records it pending, so its next search polls. That
  * skip happens only while the shard is active, its index has no explicit refresh interval, and no non-realtime get
  * came lately (`AspenSearchEngine.allowSearchIdleOptimization`); otherwise Elasticsearch runs the non-blocking
  * `maybeRefresh`, skipped behind a poll in flight (on a held engine it wakes the primary, and polls after), so once
  * the scheduled refresh completes, with no refresh pending and the announcement still unshown, the handler queues
  * `refreshForAnnouncement`. A missing shard, or an engine that is not an `AspenSearchEngine` (a copy still recovering,
  * which opens the newest point as it starts), ignores it. It answers OK in every case: the sender has nothing to do
  * with a failure
  */
final class TransportAspenPublishedAction @Inject() (transportService: TransportService,
                                                     actionFilters: ActionFilters,
                                                     clusterService: ClusterService,
                                                     indicesService: IndicesService)
    extends TransportAction[AspenPublishedRequest, ActionResponse.Empty](TransportAspenPublishedAction.Name,
      actionFilters, transportService.getTaskManager, EsExecutors.DIRECT_EXECUTOR_SERVICE):
  import TransportAspenPublishedAction.log

  transportService.registerRequestHandler(TransportAspenPublishedAction.NodeName,
    transportService.getThreadPool.executor(ThreadPool.Names.REFRESH), (in: StreamInput) => AspenPublishedRequest(in),
    (request: AspenPublishedRequest, channel: TransportChannel, _: Task) =>
      try received(request)
      catch
        case NonFatal(e) => log.debug(s"${request.shardId}: an announcement failed on this node", e)
      channel.sendResponse(ActionResponse.Empty.INSTANCE))

  override protected def doExecute(task: Task, request: AspenPublishedRequest,
                                   listener: ActionListener[ActionResponse.Empty]): Unit =
    ActionListener.run(listener, (l: ActionListener[ActionResponse.Empty]) =>
      val state = clusterService.state()
      val shardId = request.shardId
      val routing = state.globalRoutingTable().indexRouting(state.metadata(), shardId.getIndex)
      val copies =
        if routing.isEmpty || shardId.id >= routing.get.size then Seq.empty
        else routing.get.shard(shardId.id).assignedUnpromotableShards().asScala.toSeq
      val nodes = copies.map(_.currentNodeId).distinct.flatMap(id => Option(state.nodes().get(id)))
      // Responds once every send has ended (a reply, a failure or the timeout), at once with no node: the announcer
      // keeps one announcement in flight per engine, so a slow replica delays the next rather than piling them up
      Using.resource(new RefCountingRunnable(() => l.onResponse(ActionResponse.Empty.INSTANCE))): refs =>
        for node <- nodes do
          transportService.sendRequest(node, TransportAspenPublishedAction.NodeName, request,
            TransportRequestOptions.timeout(TransportAspenPublishedAction.SendTimeout),
            TransportResponseHandler.empty(TransportResponseHandler.TRANSPORT_WORKER, ActionListener.releaseAfter(
              ActionListener.wrap((_: Void) => (),
                (e: Exception) => log.debug(s"$shardId: announcing to ${node.getName} failed", e)),
              refs.acquire()))))

  /** Gives `request`'s announcement to this node's copy of its shard, if that copy is a search engine */
  private def received(request: AspenPublishedRequest): Unit =
    if !TransportAspenPublishedAction.dropped.contains(request.shardId.getIndexName) then
      val shard = Option(indicesService.indexService(request.shardId.getIndex))
        .flatMap(s => Option(s.getShardOrNull(request.shardId.id)))
      for s <- shard do
        // Not waiting on the refresh pool for an engine reset; the engine missing, the announcement is ignored
        s.tryWithEngineOrNull[Option[AspenSearchEngine]]:
          case engine: AspenSearchEngine => Some(engine)
          case _ => None
        .filter(_.announced(request.primaryTerm, request.version))
        .foreach: engine =>
          if s.isSearchIdle then
            // Elasticsearch skips the refresh, recording it pending, only if the shard is also active, its index has no
            // explicit refresh interval and no non-realtime get came lately; otherwise it runs the non-blocking
            // maybeRefresh, which skips behind a poll in flight that may have read Aspen before the publish (on a held
            // engine it wakes the primary first, then polls, blocking). Then, with nothing pending, the announcement
            // still unshown, a blocking refresh is queued: nothing else may poll (refresh_interval -1)
            s.scheduledRefresh(ActionListener.running(() => afterScheduledRefresh(s, engine)))
          else engine.refreshForAnnouncement()

  /** After a search-idle shard's scheduled refresh for an announcement, on response or failure (perhaps on another
    * thread): queues a blocking refresh unless the shard recorded a refresh pending, which its next search runs, or the
    * announcement is shown
    */
  private def afterScheduledRefresh(shard: IndexShard, engine: AspenSearchEngine): Unit =
    try
      if !shard.hasRefreshPending && engine.announcementUnshown then
        engine.refreshForAnnouncement()
    catch
      case NonFatal(e) => log.debug(s"${shard.shardId}: refreshing for an announcement failed on this node", e)

object TransportAspenPublishedAction:
  val Name = "internal:aspen/published"

  val TYPE: ActionType[ActionResponse.Empty] = new ActionType[ActionResponse.Empty](Name)

  /** The node-level request, sent to each node holding a search copy */
  val NodeName: String = Name + "[n]"

  /** The longest a node-level send is waited for: a replica that does not answer delays its shard's next
    * announcement by at most this
    */
  val SendTimeout: TimeValue = TimeValue.timeValueSeconds(10)

  /** Tests: names of indices whose announcements each node answers OK and ignores */
  val dropped: java.util.Set[String] = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

  private val log = LogManager.getLogger(classOf[TransportAspenPublishedAction])
