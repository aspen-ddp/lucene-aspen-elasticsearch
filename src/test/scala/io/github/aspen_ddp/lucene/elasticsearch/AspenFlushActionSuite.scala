package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.ActionListenerResponseHandler
import org.elasticsearch.action.support.PlainActionFuture
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.index.shard.{IndexShard, ShardId}
import org.elasticsearch.transport.{TransportRequestOptions, TransportResponseHandler, TransportService}

import scala.util.Using

/** A search replica having its primary flush (`TransportAspenFlushAction`), on two nodes: the primary on one, the
  * replica on the other
  */
class AspenFlushActionSuite extends AspenElasticsearchSuite:
  import AspenClusterOps.*

  private val Index = "flushed"

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  /** Runs `body` with the primary's and the replica's nodes, the index holding 5 acknowledged writes in no commit */
  private def withUnflushed[T](body: (TestCluster, Int, Int) => T) =
    withAspenCluster(2): cluster =>
      create(cluster, Index, aspenIndex(1, "index.number_of_replicas" -> "1", "index.refresh_interval" -> "-1",
        "index.translog.flush_threshold_size" -> "1gb"))
      val primary = cluster.nodeOf(Index, 0)
      for i <- 0 until 5 do
        cluster.client(primary).prepareIndex(Index).setId(i.toString).setSource("n", i).get(timeout)
      body(cluster, primary, 1 - primary)

  private def shardId(cluster: TestCluster): ShardId = shardOn(cluster, cluster.nodeOf(Index, 0), Index).shardId

  private def generation(shard: IndexShard): Long = shard.getEngineOrNull.getLastCommittedSegmentInfos.getGeneration

  atest("the action, called on the replica's node, flushes the primary and answers its commit's generation"):
    withUnflushed: (cluster, primary, replica) =>
      val before = generation(shardOn(cluster, primary, Index))
      val response = cluster.client(replica)
        .execute(TransportAspenFlushAction.TYPE, new AspenFlushRequest(shardId(cluster))).actionGet(timeout)
      response.generation should be > before
      response.generation shouldBe generation(shardOn(cluster, primary, Index))

  atest("a node that does not hold the started primary refuses to flush for it"):
    withUnflushed: (cluster, _, replica) =>
      val transport = cluster.node(replica).injector().getInstance(classOf[TransportService])
      val answer = new PlainActionFuture[AspenFlushResponse]()
      transport.sendRequest(transport.getLocalNode, TransportAspenFlushAction.NodeName,
        new AspenFlushRequest(shardId(cluster)), TransportRequestOptions.EMPTY,
        new ActionListenerResponseHandler[AspenFlushResponse](answer,
          in => new AspenFlushResponse(in), TransportResponseHandler.TRANSPORT_WORKER))
      val e = intercept[Exception](answer.actionGet(timeout))
      e.getMessage should include("not its started primary")

  atest("the replica's last commit, flushed first, holds every acknowledged write"):
    withUnflushed: (cluster, _, replica) =>
      Using.resource(shardOn(cluster, replica, Index).acquireLastIndexCommit(true)): ref =>
        ref.getIndexCommit.getUserData.get(SequenceNumbers.MAX_SEQ_NO) shouldBe "4"
