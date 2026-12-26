package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.lucene.store.AlreadyClosedException
import org.elasticsearch.ExceptionsHelper
import org.elasticsearch.action.{ActionListenerResponseHandler, NoShardAvailableActionException}
import org.elasticsearch.action.support.PlainActionFuture
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.index.shard.{IndexShard, ShardId, ShardNotInPrimaryModeException}
import org.elasticsearch.transport.{TransportRequestOptions, TransportResponseHandler, TransportService}

import java.util.concurrent.{CompletableFuture, TimeUnit}
import scala.util.{Try, Using}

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
      refusal(answer.actionGet(timeout)) shouldBe a[ShardNotInPrimaryModeException]

  private def refusal(request: => Any): Throwable = ExceptionsHelper.unwrapCause(intercept[Exception](request))

  private def flush(cluster: TestCluster, node: Int, shardId: ShardId): AspenFlushResponse =
    cluster.client(node).execute(TransportAspenFlushAction.TYPE, new AspenFlushRequest(shardId)).actionGet(timeout)

  atest("a shard with no active primary cannot be flushed"):
    withAspenCluster(1): cluster =>
      cluster.client().admin().indices().prepareCreate(Index).setWaitForActiveShards(0)
        .setSettings(aspenIndex(1, "index.routing.allocation.require._name" -> "nowhere")).get(timeout)
      val index = cluster.state().metadata.getProject(ProjectId.DEFAULT).index(Index).getIndex
      refusal(flush(cluster, 0, new ShardId(index, 0))) shouldBe a[NoShardAvailableActionException]

  atest("a primary that has handed its shard off refuses, and a replica waits for the new one, losing nothing"):
    val hooks = RelocationHooks.Registrations()
    val gate = RelocationHooks.Gate()
    withAspenCluster(3): cluster =>
      try
        create(cluster, Index, aspenIndex(1, "index.number_of_replicas" -> "1", "index.refresh_interval" -> "-1",
          "index.translog.flush_threshold_size" -> "1gb"))
        waitForSettled(cluster, Index)
        val primary = cluster.nodeOf(Index, 0)
        val replicaId = shardsOf(cluster, Index).find(!_.primary).get.currentNodeId
        val replica = cluster.running.find(cluster.nodeId(_) == replicaId).get
        val target = cluster.running.find(n => n != primary && n != replica).get
        for i <- 0 until 5 do
          cluster.client(primary).prepareIndex(Index).setId(i.toString).setSource("n", i).get(timeout)
        hooks.on(RelocationHooks.Point.BeforeHandoff, cluster, Index)(gate.hold())
        move(cluster, Index, 0, primary, target)
        gate.awaitReached()
        shardOn(cluster, primary, Index).getEngineOrNull shouldBe an[AspenSearchEngine]
        refusal(flush(cluster, replica, shardId(cluster))) shouldBe a[ShardNotInPrimaryModeException]
        val acquired = CompletableFuture.supplyAsync: () =>
          Using.resource(shardOn(cluster, replica, Index).acquireLastIndexCommit(true)): ref =>
            ref.getIndexCommit.getUserData.get(SequenceNumbers.MAX_SEQ_NO)
        Thread.sleep(500)
        acquired.isDone shouldBe false
        gate.release()
        acquired.get(60, TimeUnit.SECONDS) shouldBe "4"
        waitForSettled(cluster, Index)
        cluster.nodeOf(Index, 0) shouldBe target
      finally
        gate.release()
        hooks.reset()

  atest("a primary swapped out by a hand-off between the check of its engine and the flush refuses"):
    val hooks = RelocationHooks.Registrations()
    val swapped = RelocationHooks.Gate()
    val checked = RelocationHooks.Gate()
    withAspenCluster(2): cluster =>
      try
        create(cluster, Index, aspenIndex(1))
        val primary = cluster.nodeOf(Index, 0)
        hooks.on(RelocationHooks.Point.BeforeHandoff, cluster, Index)(swapped.hold())
        TransportAspenFlushAction.beforeFlush = id => if id.getIndexName == Index then checked.hold()
        val answer = CompletableFuture.supplyAsync(() => Try(flush(cluster, primary, shardId(cluster))))
        checked.awaitReached()
        move(cluster, Index, 0, primary, 1 - primary)
        swapped.awaitReached()
        checked.release()
        val refused = answer.get(30, TimeUnit.SECONDS)
        ExceptionsHelper.unwrapCause(refused.failed.get) shouldBe an[AlreadyClosedException]
        swapped.release()
        waitForSettled(cluster, Index)
        succeed
      finally
        TransportAspenFlushAction.beforeFlush = _ => ()
        checked.release()
        swapped.release()
        hooks.reset()

  atest("the replica's last commit, flushed first, holds every acknowledged write"):
    withUnflushed: (cluster, _, replica) =>
      Using.resource(shardOn(cluster, replica, Index).acquireLastIndexCommit(true)): ref =>
        ref.getIndexCommit.getUserData.get(SequenceNumbers.MAX_SEQ_NO) shouldBe "4"
