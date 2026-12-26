package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenIndex, NoSuchIndex}
import org.elasticsearch.action.admin.indices.shrink.{ResizeRequest, ResizeType, TransportResizeAction}
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.seqno.SequenceNumbers
import org.scalatest.Assertion

import java.nio.file.Files
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.{Failure, Try, Using}

/** Shrinks of Aspen indices: the target's shards copy the source's from the last commit of whichever copies are on the
  * node, a search replica's among them, and lose no acknowledged write. No write flushes a source here
  */
class AspenShrinkSuite extends AspenElasticsearchSuite:
  import AspenClusterOps.*

  private val Source = "source"
  private val Target = "target"

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private def sourceIndex(shards: Int, extra: (String, String)*): Settings =
    aspenIndex(shards, ("index.translog.flush_threshold_size" -> "1gb") +: extra*)

  private def update(cluster: TestCluster, index: String, settings: (String, String | Null)*): Unit =
    val b = Settings.builder()
    settings.foreach((k, v) => if v == null then b.putNull(k) else b.put(k, v))
    cluster.client(cluster.master).admin().indices().prepareUpdateSettings(index).setSettings(b).get(timeout)

  /** Blocks writes to `source` and shrinks it to `target`, of `shards` shards, without waiting for them */
  private def startShrink(cluster: TestCluster, source: String, target: String, shards: Int,
                          settings: (String, String | Null)*): Unit =
    update(cluster, source, "index.blocks.write" -> "true")
    val request = new ResizeRequest(timeout, timeout, ResizeType.SHRINK, source, target)
    val b = Settings.builder().put("index.number_of_shards", shards)
    settings.foreach((k, v) => if v == null then b.putNull(k) else b.put(k, v))
    request.setTargetIndexSettings(b)
    request.setWaitForActiveShards(0)
    cluster.client(cluster.master).execute(TransportResizeAction.TYPE, request).actionGet(timeout)

  /** `startShrink`, waiting until `target` is green and settled */
  private def shrink(cluster: TestCluster, source: String, target: String, shards: Int,
                     settings: (String, String | Null)*): Unit =
    startShrink(cluster, source, target, shards, settings*)
    waitForSettled(cluster, target)

  private def delete(cluster: TestCluster, index: String): Unit =
    cluster.client(cluster.master).admin().indices().prepareDelete(index).get(timeout)

  private def ids(range: Range): Seq[String] = range.map(_.toString)

  /** Asserts `index` holds exactly the documents `expected` */
  private def holds(cluster: TestCluster, index: String, expected: Range): Assertion =
    withClue(s"$index: "):
      countIds(cluster, index, ids(expected)) shouldBe expected.size
      count(cluster, index) shouldBe expected.size

  private def aspenIndexExists(name: String): Boolean =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)) match
      case Failure(_: NoSuchIndex) => false
      case Failure(e) => throw e
      case _ => true

  private val NoReplicas = "index.number_of_replicas" -> "0"

  atest("4 shards shrink to 2 and to 1, with their updates and deletes, and the targets need nothing of the source"):
    withAspenCluster(1): cluster =>
      create(cluster, Source, sourceIndex(4))
      indexDocs(cluster, Source, 0 until 60)
      indexDocs(cluster, Source, 0 until 20)
      for id <- 50 until 60 do
        cluster.client().prepareDelete(Source, id.toString).get(timeout)
      shrink(cluster, Source, "two", 2, NoReplicas)
      shrink(cluster, Source, "one", 1, NoReplicas)
      shardsOf(cluster, "two") should have size 2
      shardsOf(cluster, "one") should have size 1
      for target <- Seq("two", "one") do
        holds(cluster, target, 0 until 50)
        update(cluster, target, "index.blocks.write" -> null)
        // An update of a copied document replaces it
        indexDocs(cluster, target, 40 until 70)
        holds(cluster, target, 0 until 70)
      delete(cluster, Source)
      cluster.stopNode(0, await = false)
      cluster.startNode(0)
      for target <- Seq("two", "one") do
        cluster.waitForGreen(target)
        holds(cluster, target, 0 until 70)
      succeed

  /** Runs `body` on two nodes, node 1 with `node1`: `Source`'s primaries on node 0 and its replicas on node 1, which
    * have seen no commit of its `Docs` documents
    */
  private def withReplicasOnly[T](node1: Settings = Settings.EMPTY)(body: TestCluster => T) =
    withAspenCluster(2, nodeSettings = i => if i == 1 then node1 else Settings.EMPTY): cluster =>
      create(cluster, Source, sourceIndex(2, NoReplicas, "index.routing.allocation.require._name" -> "node-0"))
      update(cluster, Source, "index.routing.allocation.require._name" -> null, "index.number_of_replicas" -> "1")
      waitForSettled(cluster, Source)
      indexDocs(cluster, Source, 0 until Docs)
      for shard <- 0 until 2 do
        cluster.nodeOf(Source, shard) shouldBe 0
        Using.resource(shardOn(cluster, 1, Source, shard).acquireLastIndexCommit(false)): ref =>
          ref.getIndexCommit.getUserData.get(SequenceNumbers.MAX_SEQ_NO) shouldBe "-1"
      body(cluster)

  private val Docs = 40
  private val OnNode1 = Seq(NoReplicas, "index.routing.allocation.require._name" -> "node-1")

  atest("a shrink on a node holding only replicas loses no unflushed write"):
    withReplicasOnly(): cluster =>
      shrink(cluster, Source, Target, 1, OnNode1*)
      cluster.nodeOf(Target, 0) shouldBe 1
      holds(cluster, Target, 0 until Docs)

  atest("a shrink on a hot node holding only replicas loses no unflushed write"):
    withReplicasOnly(Settings.builder().put(AspenNodeSettings.NodeTier.getKey, "hot").build()): cluster =>
      Files.exists(cluster.shardPaths(1, Source, 0).head.resolve(AspenMirrors.Folder)) shouldBe true
      shrink(cluster, Source, Target, 1, OnNode1*)
      cluster.nodeOf(Target, 0) shouldBe 1
      holds(cluster, Target, 0 until Docs)

  atest("a failed flush fails the shrink's recovery, and its retry loses nothing"):
    withReplicasOnly(): cluster =>
      val failed = watchFailedAllocations(cluster, Target)
      TransportAspenFlushAction.failNext(Source, 1)
      shrink(cluster, Source, Target, 1, OnNode1*)
      failed.size should be > 0
      failed.peek should include("simulated failure to flush")
      holds(cluster, Target, 0 until Docs)

  atest("a shrink's recovery that failed midway through its copy is retried cleanly"):
    withAspenCluster(1): cluster =>
      create(cluster, Source, sourceIndex(3))
      indexDocs(cluster, Source, 0 until Docs)
      val sources = (0 until 3).map(AspenDirectoryFactory.indexName(cluster.indexUUID(Source), _)).toSet
      val failed = watchFailedAllocations(cluster, Target)
      TestAspenSystems.failOutput(cluster.systemId.get, sources, after = 4)
      shrink(cluster, Source, Target, 1, NoReplicas)
      TestAspenSystems.outputFailed(cluster.systemId.get) shouldBe true
      failed.size should be > 0
      holds(cluster, Target, 0 until Docs)

  atest("a separated index gathered on a search node shrinks there, and its new primary moves to an index node"):
    val copies = Seq("index", "index", "search")
    withAspenCluster(3, nodeSettings = i => Settings.builder().put("aspen.node.copies", copies(i)).build()): cluster =>
      create(cluster, Source, sourceIndex(2, "index.aspen.primary_searchable" -> "false"))
      if cluster.nodeOf(Source, 0) == cluster.nodeOf(Source, 1) then
        val from = cluster.nodeOf(Source, 1)
        move(cluster, Source, 1, from, 1 - from)
      waitForSettled(cluster, Source)
      cluster.nodeOf(Source, 0) should not be cluster.nodeOf(Source, 1)
      indexDocs(cluster, Source, 0 until Docs)
      shrink(cluster, Source, Target, 1, "index.number_of_replicas" -> "1")
      cluster.nodeOf(Target, 0) should be < 2
      shardsOf(cluster, Target).filterNot(_.primary).map(_.currentNodeId) shouldBe Seq(cluster.nodeId(2))
      holds(cluster, Target, 0 until Docs)

  atest("source shards with no documents shrink"):
    withAspenCluster(1): cluster =>
      create(cluster, Source, sourceIndex(4))
      indexDocs(cluster, Source, 0 until 1)
      shrink(cluster, Source, Target, 1, NoReplicas)
      holds(cluster, Target, 0 until 1)
      create(cluster, "nothing", sourceIndex(2))
      shrink(cluster, "nothing", "still-nothing", 1, NoReplicas)
      count(cluster, "still-nothing") shouldBe 0

  atest("an index made by a shrink shrinks again"):
    withAspenCluster(1): cluster =>
      create(cluster, Source, sourceIndex(4))
      indexDocs(cluster, Source, 0 until Docs)
      shrink(cluster, Source, "two", 2, NoReplicas)
      delete(cluster, Source)
      shrink(cluster, "two", "one", 1, NoReplicas)
      delete(cluster, "two")
      holds(cluster, "one", 0 until Docs)

  atest("a shrink that names no replica count gives its target Elasticsearch's default of 1, a search replica"):
    withAspenCluster(2): cluster =>
      create(cluster, Source, sourceIndex(2, "index.routing.allocation.require._name" -> "node-0"))
      indexDocs(cluster, Source, 0 until Docs)
      shrink(cluster, Source, Target, 1, "index.routing.allocation.require._name" -> null)
      cluster.state().metadata.getProject(ProjectId.DEFAULT).index(Target).getNumberOfReplicas shouldBe 1
      shardsOf(cluster, Target).filterNot(_.primary).map(_.role.isPromotableToPrimary) shouldBe Seq(false)
      holds(cluster, Target, 0 until Docs)

  atest("a shrunk index force-merged to one segment keeps every document once its source is deleted, as ILM does"):
    withAspenCluster(1): cluster =>
      create(cluster, Source, sourceIndex(3))
      for batch <- 0 until 3 do indexDocs(cluster, Source, batch * 10 until (batch + 1) * 10)
      shrink(cluster, Source, Target, 1, NoReplicas)
      cluster.client().admin().indices().prepareForceMerge(Target).setMaxNumSegments(1).setFlush(true).get(timeout)
        .getFailedShards shouldBe 0
      val sources = (0 until 3).map(AspenDirectoryFactory.indexName(cluster.indexUUID(Source), _))
      delete(cluster, Source)
      // Until its data is gone from Aspen too; then the target is opened anew, with no reader or cache from before
      eventually(TestCluster.Timeout)(sources.forall(!aspenIndexExists(_))) shouldBe true
      cluster.stopNode(0, await = false)
      cluster.startNode(0)
      cluster.waitForGreen(Target)
      shardOn(cluster, 0, Target).segmentStats(false, false).getCount shouldBe 1
      holds(cluster, Target, 0 until 30)
