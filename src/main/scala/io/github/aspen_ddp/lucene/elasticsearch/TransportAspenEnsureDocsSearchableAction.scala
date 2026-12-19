package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.ElasticsearchException
import org.elasticsearch.action.{ActionListener, ActionResponse}
import org.elasticsearch.action.admin.indices.refresh.TransportShardRefreshAction
import org.elasticsearch.action.support.{ActionFilters, TransportAction}
import org.elasticsearch.action.support.replication.{BasicReplicationRequest, ReplicationResponse}
import org.elasticsearch.action.termvectors.EnsureDocsSearchableAction
import org.elasticsearch.action.termvectors.EnsureDocsSearchableAction.EnsureDocsSearchableRequest
import org.elasticsearch.client.internal.node.NodeClient
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver
import org.elasticsearch.cluster.service.ClusterService
import org.elasticsearch.common.util.concurrent.EsExecutors
import org.elasticsearch.index.shard.ShardId
import org.elasticsearch.injection.guice.Inject
import org.elasticsearch.tasks.Task
import org.elasticsearch.transport.TransportService

/** Makes a shard's documents searchable on its search replicas, for a realtime term-vectors or multi-term-vectors
  * request that landed on a replica: Elasticsearch runs this action (`EnsureDocsSearchableAction`, registered by
  * Elasticsearch only in stateless mode) on the replica's node before reading the documents from the replica's
  * searcher, which shows only what the primary has published.
  *
  * It runs where it is called, with the shard number the caller set, and runs Elasticsearch's shard refresh for that
  * shard: the primary refreshes, publishing its point to Aspen, then sends the unpromotable refresh to every search
  * replica, which replies once it shows that point. The documents asked for are not looked up: a refresh makes every
  * document indexed before it searchable, theirs included.
  *
  * Local by design. `EnsureDocsSearchableRequest` does not serialize its shard number (it arrives as 0), so a handler
  * reached over the network would refresh shard 0. This one cannot be: it is a plain `TransportAction`, which
  * registers no transport handler, and Elasticsearch's callers (`TransportTermVectorsAction`,
  * `TransportShardMultiTermsVectorAction`) execute it on their own node through the node client. The hop that crosses
  * the network is the shard refresh, a replication request that carries the whole `ShardId` to the primary's node and
  * on to the replicas. A remote call, should Elasticsearch ever make one, fails for want of a handler rather than
  * refreshing another shard. (Stateless's handler is a single-shard action whose shard-level request carries the
  * `ShardId`; a Scala subclass cannot call into that base class's protected request wrapper, and it would gain nothing
  * here)
  */
final class TransportAspenEnsureDocsSearchableAction @Inject() (transportService: TransportService,
                                                                actionFilters: ActionFilters,
                                                                clusterService: ClusterService,
                                                                resolver: IndexNameExpressionResolver,
                                                                client: NodeClient)
    extends TransportAction[EnsureDocsSearchableRequest, ActionResponse.Empty](EnsureDocsSearchableAction.TYPE.name(),
      actionFilters, transportService.getTaskManager, EsExecutors.DIRECT_EXECUTOR_SERVICE):

  override protected def doExecute(task: Task, request: EnsureDocsSearchableRequest,
                                   listener: ActionListener[ActionResponse.Empty]): Unit =
    ActionListener.run(listener, (l: ActionListener[ActionResponse.Empty]) =>
      val index = resolver.concreteSingleIndex(clusterService.state(), request)
      val shardId = new ShardId(index, request.shardId())
      // The coordinator's shard count summary, carried over as the request asks
      val refresh = new BasicReplicationRequest(shardId, request.getSplitShardCountSummary)
      refresh.setParentTask(clusterService.localNode().getId, task.getId)
      client.execute(TransportShardRefreshAction.TYPE, refresh,
        l.delegateFailureAndWrap((ll: ActionListener[ActionResponse.Empty], r: ReplicationResponse) =>
          val failures = r.getShardInfo.getFailures
          if failures.nonEmpty then
            throw new ElasticsearchException("failed to refresh [{}]", failures.head.getCause, shardId)
          ll.onResponse(ActionResponse.Empty.INSTANCE))))
