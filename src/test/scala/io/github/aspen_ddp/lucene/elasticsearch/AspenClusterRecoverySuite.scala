package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, NoSuchIndex}
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import org.apache.logging.log4j.{Level, LogManager}
import org.elasticsearch.action.admin.indices.template.put.{PutComponentTemplateAction,
  TransportPutComposableIndexTemplateAction}
import org.elasticsearch.action.ingest.{PutPipelineRequest, PutPipelineTransportAction}
import org.elasticsearch.cluster.{ClusterState, ClusterStateUpdateTask, NodeConnectionsService}
import org.elasticsearch.cluster.action.shard.ShardStateAction
import org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService
import org.elasticsearch.cluster.coordination.{ClusterFormationFailureHelper, Coordinator}
import org.elasticsearch.cluster.metadata.{ComponentTemplate, ComposableIndexTemplate, DataStreamFailureStore,
  DataStreamOptions, Metadata, ProjectId, ProjectMetadata, Template}
import org.elasticsearch.cluster.routing.ShardRoutingState
import org.elasticsearch.cluster.routing.allocation.AllocationService
import org.elasticsearch.cluster.service.MasterService
import org.elasticsearch.common.bytes.BytesArray
import org.elasticsearch.common.compress.CompressedXContent
import org.elasticsearch.common.logging.Loggers
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.discovery.FileBasedSeedHostsProvider
import org.elasticsearch.gateway.{GatewayService, PersistedClusterStateService}
import org.elasticsearch.index.IndexService
import org.elasticsearch.index.engine.Engine
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.indices.cluster.IndicesClusterStateService
import org.elasticsearch.xcontent.XContentType
import org.scalatest.Assertion

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** A cluster in the cluster state mode loses every node, with its disk, and new machines bring it back from Aspen
  * alone: nodes with other names, addresses and IDs and empty data paths, started without `cluster.initial_master_nodes`. The
  * nodes die as `TestCluster.crashAll` has them die: nothing of them reaches Aspen after that moment
  */
class AspenClusterRecoverySuite extends AspenElasticsearchSuite:
  // What nodes without a master, or cut off from Aspen, log, and what closing a node that is dead to Aspen does
  List(classOf[ClusterFormationFailureHelper], classOf[StoreHeartbeatService], classOf[AspenNodeConnection],
    classOf[AspenHeartbeatStore], classOf[AspenStateTenure], classOf[Coordinator], classOf[MasterService],
    classOf[NodeConnectionsService], classOf[FileBasedSeedHostsProvider], classOf[Engine],
    classOf[IndicesClusterStateService], classOf[PersistedClusterStateService], classOf[AllocationService],
    classOf[ShardStateAction], classOf[IndexService]).foreach: c =>
      Loggers.setLevel(LogManager.getLogger(c), Level.OFF)

  private def settings(kv: (String, Any)*): Settings =
    val b = Settings.builder()
    kv.foreach((k, v) => b.put(k, v.toString))
    b.build()

  /** The mode, with heartbeats every `heartbeat` seconds, which expire after two */
  private def inMode(heartbeat: Int): Settings =
    settings("aspen.cluster_state.enabled" -> true, "aspen.cluster_state.heartbeat_frequency" -> s"${heartbeat}s")

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private def project(cluster: TestCluster, node: Int): ProjectMetadata =
    cluster.state(node).metadata.getProject(ProjectId.DEFAULT)

  private def admin(cluster: TestCluster) = cluster.client(cluster.running.head).admin().indices()

  private val Note = "cluster.metadata.note"

  /** Of lucene-aspen, which makes a lock's transactions and no others */
  private val Fence = "io.github.aspen_ddp.lucene.impl.Fence"

  /** Stores `value` in the cluster state through node `node`, as a setting nothing depends on; whether that was
    * acknowledged
    */
  private def note(cluster: TestCluster, node: Int, value: String, within: FiniteDuration = TestCluster.Timeout)
      : Boolean =
    val limit = TestCluster.timeValue(within)
    Try(cluster.client(node).admin().cluster().prepareUpdateSettings(limit, limit)
      .setPersistentSettings(settings(Note -> value)).get(TestCluster.timeValue(within * 2)).isAcknowledged)
      .getOrElse(false)

  private def noted(cluster: TestCluster, node: Int): String =
    cluster.state(node).metadata.persistentSettings.get(Note)

  private def masterOf(cluster: TestCluster, node: Int): Option[String] =
    Option(cluster.state(node).nodes.getMasterNodeId)

  /** Whether node `node` shows the metadata it has: a new master's first state shows none of it */
  private def recovered(cluster: TestCluster, node: Int): Boolean =
    !cluster.state(node).blocks.hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK)

  /** Waits until every primary is active, as node `node` sees it */
  private def awaitPrimaries(cluster: TestCluster, node: Int): Assertion =
    eventually(60.seconds):
      val table = cluster.state(node).routingTable(ProjectId.DEFAULT)
      recovered(cluster, node) && project(cluster, node).indices.keySet.asScala.forall(i =>
        table.hasIndex(i) && table.index(i).allPrimaryShardsActive)
    .shouldBe(true)

  private def primaryTerms(cluster: TestCluster): Map[(String, Int), Long] =
    val indices = project(cluster, cluster.running.head).indices.values.asScala
    val terms = for i <- indices; shard <- 0 until i.getNumberOfShards yield
      (i.getIndex.getName, shard) -> i.primaryTerm(shard)
    terms.toMap

  // ---- Losing everything ----

  /** What a loss changes in the metadata: who the master is and its term, and what each shard's new copies change */
  private val ExpectedDifferences = List(
    "/meta-data/version",
    // The health node task is assigned again
    "/meta-data/persistent_tasks/last_allocation_id",
    "/meta-data/cluster_coordination/(term|last_committed_config/0|last_accepted_config/0)",
    "index/[^/]+/[^/]+/(version|primary_terms/.*|in_sync_allocations/.*)",
    // Goes on, once the last leases have expired
    "/meta-data/aspen_deletions/.*").map(_.r)

  private val Stream = "stream-a"

  /** Gives the cluster at least one of each kind of metadata, and indices of several kinds */
  private def fill(cluster: TestCluster, docs: AckedDocs): Unit =
    val client = cluster.client(cluster.running.head)
    client.admin().cluster().prepareUpdateSettings(timeout, timeout)
      .setPersistentSettings(settings("cluster.max_shards_per_node" -> 777)).get().isAcknowledged shouldBe true
    val mapping = """{"properties": {"@timestamp": {"type": "date"}, "n": {"type": "long"}}}"""
    val component = PutComponentTemplateAction.Request("mapped")
    component.componentTemplate(new ComponentTemplate(
      Template.builder().mappings(new CompressedXContent(mapping)).build(), 3L, java.util.Map.of("by", "test")))
    client.execute(PutComponentTemplateAction.INSTANCE, component).actionGet(timeout).isAcknowledged shouldBe true
    val stream = ComposableIndexTemplate.builder().indexPatterns(java.util.List.of("stream-*")).priority(1000L)
      .componentTemplates(java.util.List.of("mapped"))
      .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
      .template(Template.builder().dataStreamOptions(
        new DataStreamOptions.Template(new DataStreamFailureStore.Template(true, null))).build()).build()
    client.execute(TransportPutComposableIndexTemplateAction.TYPE,
      new TransportPutComposableIndexTemplateAction.Request("stream").indexTemplate(stream)).actionGet(timeout)
      .isAcknowledged shouldBe true
    admin(cluster).preparePutTemplate("legacy").setPatterns(java.util.List.of("legacy-*"))
      .setSettings(settings("index.refresh_interval" -> "7s")).get().isAcknowledged shouldBe true
    client.execute(PutPipelineTransportAction.TYPE, new PutPipelineRequest(timeout, timeout, "pipeline",
      new BytesArray("""{"description": "none", "processors": []}"""), XContentType.JSON)).actionGet(timeout)
      .isAcknowledged shouldBe true

    admin(cluster).prepareCreate("sharded").setMapping(mapping)
      .setSettings(settings("index.number_of_shards" -> 3)).get()
    admin(cluster).prepareCreate("replicated").setSettings(settings("index.number_of_replicas" -> 1))
      .setWaitForActiveShards(1).get()
    admin(cluster).prepareCreate("closed").get()
    admin(cluster).prepareAliases(timeout, timeout)
      .addAlias("sharded", "few", QueryBuilders.rangeQuery("n").lt(5)).get().isAcknowledged shouldBe true
    admin(cluster).prepareUpdateSettings("replicated")
      .setSettings(settings("index.max_result_window" -> 1234)).get().isAcknowledged shouldBe true
    docs.index(cluster, "legacy-1", "a", """{"n": 1}""")
    docs.index(cluster, AspenEveryIndexSuite.ManagedIndex, "user", """{"name": "someone"}""")

  /** Writes documents of round `round`: some flushed, and then more that are neither flushed nor refreshed, among them
    * updates and deletes of both
    */
  private def write(cluster: TestCluster, docs: AckedDocs, round: Int): Unit =
    val targets = Seq("sharded", "replicated")
    def some(phase: String): Unit =
      for index <- targets; n <- 0 until 12 do
        docs.index(cluster, index, s"$round-$phase-$n", s"""{"n": $n, "phase": "$phase"}""")
    some("flushed")
    docs.index(cluster, Stream, null, s"""{"@timestamp": "2026-01-01T00:00:00Z", "n": $round}""")
    docs.index(cluster, "closed", s"$round", s"""{"n": $round}""")
    admin(cluster).prepareFlush().setForce(true).get().getFailedShards shouldBe 0
    some("logged")
    for index <- targets; phase <- Seq("flushed", "logged") do
      docs.update(cluster, index, s"$round-$phase-1", """{"n": 100}""", s"""{"n": 100, "phase": "$phase"}""")
      docs.delete(cluster, index, s"$round-$phase-2")
    docs.index(cluster, Stream, null, s"""{"@timestamp": "2026-01-01T00:00:00Z", "n": ${round + 10}}""")
    docs.fail(cluster, Stream, """{"@timestamp": "2026-01-01T00:00:00Z", "n": "not a number"}""")
    docs.index(cluster, AspenEveryIndexSuite.ManagedIndex, s"key-$round", s"""{"key": $round}""")

  for nodes <- List(3, 1) do
    atest(s"$nodes of $nodes nodes and their disks are lost, twice, and new ones have every document and all metadata"):
      // Each round has machines of its own, which know nothing of those before
      def machines(round: Int): Range = round * nodes until (round + 1) * nodes
      withAspenCluster(3 * nodes, settings = inMode(2), firstNodes = Some(nodes),
          seeds = Some(i => machines(i / nodes)),
          plugins = Seq(classOf[AspenEveryIndexSuite.SystemPlugin], classOf[AspenEveryIndexSuite.FailureStorePlugin])):
        cluster =>
          val docs = AckedDocs()
          fill(cluster, docs)
          for round <- 0 to 1 do
            write(cluster, docs, round)
            loseAll(cluster, docs, machines(round), machines(round + 1), closed = round == 0)
          succeed

  /** Loses the nodes `old`, starts the nodes `next`, and compares */
  private def loseAll(cluster: TestCluster, docs: AckedDocs, old: Range, next: Range, closed: Boolean): Assertion =
    cluster.running shouldBe old
    // An index deleted just before the loss, whose Aspen index a lease still protects then: that it is to be deleted is
    // not forgotten
    val gone = s"gone-${old.head}"
    admin(cluster).prepareCreate(gone).get().isAcknowledged shouldBe true
    val goneUUID = cluster.indexUUID(gone)
    val goneName = AspenDirectoryFactory.indexName(goneUUID, 0)
    val lease = AspenDirectory.open(
      Await.result(AspenIndex.open(client, goneName)(using executionContext), 30.seconds),
      clusterOptions().copy(holder = "a dying node"))(using executionContext)
    // Kept in memory only, by Elasticsearch
    cluster.client(old.head).admin().cluster().prepareUpdateSettings(timeout, timeout)
      .setTransientSettings(settings("cluster.routing.rebalance.enable" -> "all")).get().isAcknowledged shouldBe true
    if closed then
      admin(cluster).prepareClose("closed").get().isAcknowledged shouldBe true
    note(cluster, old.head, s"before the loss of ${old.head}") shouldBe true
    awaitPrimaries(cluster, old.head)
    admin(cluster).prepareDelete(gone).get().isAcknowledged shouldBe true
    def pending = AspenDeletions.get(project(cluster, cluster.master)).pending.keySet
    // Recorded by an update of its own, after the deletion: lost in between, its Aspen index would stay for good (see
    // "Known gaps" in docs/Design.md)
    eventually(30.seconds)(pending.contains(goneUUID)) shouldBe true

    val master = cluster.master
    val state = cluster.state(master)
    val before = MetadataContents(state)
    val terms = primaryTerms(cluster)
    val ids = old.map(cluster.nodeId).toSet
    cluster.crashAll()
    lease.stopLeaseRenewal()
    old.foreach(cluster.wipeNode)
    old.foreach(i => Files.exists(cluster.home(i)) shouldBe false)

    val start = System.nanoTime
    cluster.startNodes(next)
    val formed = (System.nanoTime - start).nanos
    awaitPrimaries(cluster, next.head)
    if next.size > 1 then
      cluster.waitForGreen("*")
    info(s"a master after ${formed.toMillis} ms, every primary after ${(System.nanoTime - start).nanos.toMillis} ms")

    val now = cluster.state(cluster.master)
    now.metadata.clusterUUID shouldBe state.metadata.clusterUUID
    now.metadata.clusterUUIDCommitted shouldBe true
    now.nodes.getNodes.keySet.asScala.toSet shouldBe next.map(cluster.nodeId).toSet
    next.map(cluster.nodeId).toSet.intersect(ids) shouldBe empty
    now.term should be > state.term
    now.version should be > state.version
    val after = MetadataContents(now)
    before.size should be > 100
    MetadataContents.differences(before, after).filterNot(path => ExpectedDifferences.exists(_.matches(path)))
      .map(path => s"$path: ${before.get(path)} became ${after.get(path)}") shouldBe empty
    val termsNow = primaryTerms(cluster)
    termsNow.keySet shouldBe terms.keySet
    terms.foreach((shard, term) => withClue(s"$shard: ")(termsNow(shard) should be >= term))
    state.metadata.transientSettings.isEmpty shouldBe false
    now.metadata.transientSettings.isEmpty shouldBe true

    if closed then
      admin(cluster).prepareOpen("closed").get().isAcknowledged shouldBe true
      awaitPrimaries(cluster, next.head)
    docs.assertHeldBy(cluster)
    docs.assertGoesOn(cluster)
    docs.assertHeldBy(cluster)
    eventually(30.seconds)(!inAspen(goneName) && pending.isEmpty) shouldBe true
    Try(lease.close())
    // And it is a cluster to work with
    docs.index(cluster, s"new-${next.head}", "a", """{"n": 1}""")
    note(cluster, next.last, "after") shouldBe true
    cluster.fatalErrors shouldBe empty

  private def inAspen(index: String): Boolean =
    try
      Await.result(AspenIndex.open(client, index)(using executionContext), 30.seconds)
      true
    catch case _: NoSuchIndex => false

  // ---- Losing everything in the middle of a write ----

  atest("all is lost while a client indexes and another changes settings: what was acknowledged is there"):
    withAspenCluster(6, settings = inMode(2), firstNodes = Some(3), seeds = Some(i => i / 3 * 3 until i / 3 * 3 + 3)):
      cluster =>
        create(cluster, "docs", settings("index.number_of_shards" -> 3))
        val (sent, acked) = (AtomicInteger(), AtomicInteger())
        val changes = new Thread((() =>
          // A node that is closed never answers the last one
          while note(cluster, 0, sent.incrementAndGet().toString, 10.seconds) do
            acked.set(sent.get)): Runnable, "settings-changer")
        val written = indexing(cluster, "docs", 1, stopOnFailure = false): indexer =>
          changes.start()
          indexer.await(20)
          eventually(30.seconds)(acked.get >= 5) shouldBe true
          cluster.crashAll()
          indexer
        changes.join(60.seconds.toMillis)
        // It ended with a change that was under way, or just about to be
        sent.get shouldBe acked.get + 1
        (0 until 3).foreach(cluster.wipeNode)
        cluster.startNodes(3 until 6)
        awaitPrimaries(cluster, 3)
        info(s"${written.acked.size} documents and ${acked.get} changes acknowledged")
        countIds(cluster, "docs", written.acked.asScala) shouldBe written.acked.size
        noted(cluster, cluster.master).toInt should (be >= acked.get and be <= sent.get)
        note(cluster, 3, "after") shouldBe true
        cluster.fatalErrors shouldBe empty

  /** Where in a write the only node dies: at its transaction after the next `n`, not sent, or committed unseen */
  private val Cuts = for n <- 0 to 1; committed <- List(false, true) yield (n, committed)

  /** Of lucene-aspen */
  private val FileTable = "io.github.aspen_ddp.lucene.impl.FileTable"
  private val LogStore = "io.github.aspen_ddp.lucene.impl.LogStore"

  /** Whether the transaction that this thread is about to start is one of the two that store a small cluster state: the
    * first writes its files (`createComplete`, by its `attempt`), the second makes them the last commit. Not the later
    * ones that delete the files of the state before
    */
  private def storesState: Boolean =
    NodeLink.callers(FileTable).exists(m => m.startsWith("attempt") || m.startsWith("rename"))

  /** Whether it is one that appends to a translog: the first writes an operation, the second its global checkpoint */
  private def appendsToTranslog: Boolean = NodeLink.callers(LogStore).exists(_.startsWith("commitBatch"))

  atest("the only node is lost at each step of a cluster state write, and of a document's"):
    val rounds = Cuts.size * 2
    withAspenCluster(rounds + 1, settings = inMode(1), firstNodes = Some(1), seeds = Some(i => Seq(i))): cluster =>
      create(cluster, "docs", Settings.EMPTY)
      def replace(i: Int): Unit =
        cluster.crashAll()
        cluster.wipeNode(i)
        cluster.startNode(i + 1)
        awaitPrimaries(cluster, i + 1): Unit
      def link(i: Int): NodeLink = TestAspenSystems.link(cluster.systemId.get, cluster.nodeName(i)).get
      for ((n, committed), i) <- Cuts.zipWithIndex do
        withClue(s"cluster state, transaction $n, committed $committed: "):
          note(cluster, i, s"old $i") shouldBe true
          // No other change of the state is under way
          cluster.awaitCluster()
          link(i).cutAt(n, committed)(storesState)
          val acked = note(cluster, i, s"new $i", 2.seconds)
          eventually(10.seconds)(link(i).wasCut) shouldBe true
          acked shouldBe false
          replace(i)
          info(s"cluster state, transaction $n, committed $committed: ${noted(cluster, i + 1)}")
          // Stored by the second transaction, and by nothing less
          noted(cluster, i + 1) shouldBe (if n == 1 && committed then s"new $i" else s"old $i")
      for ((n, committed), k) <- Cuts.zipWithIndex do
        withClue(s"document, transaction $n, committed $committed: "):
          val i = k + Cuts.size
          def write(source: Int) = cluster.client(i).prepareIndex("docs").setId("a").setSource("n", source)
            .get(TestCluster.timeValue(5.seconds))
          val before = write(i).getVersion
          val shard = shardOn(cluster, i, "docs")
          eventually(10.seconds)(shard.getLastSyncedGlobalCheckpoint == shard.getLastKnownGlobalCheckpoint &&
            !shard.isSyncNeeded) shouldBe true
          link(i).cutAt(n, committed)(appendsToTranslog)
          val acked = Try(write(-i)).isSuccess
          eventually(10.seconds)(link(i).wasCut) shouldBe true
          replace(i)
          val found = cluster.client(i + 1).prepareGet("docs", "a").get(timeout)
          info(s"document, transaction $n, committed $committed: acknowledged $acked, found ${found.getSourceAsString}")
          // Stored by the first transaction, and not acknowledged before it
          val stored = n == 1 || committed
          if n == 0 then
            acked shouldBe false
          found.getSourceAsMap.get("n").asInstanceOf[Int] shouldBe (if stored then -i else i)
          found.getVersion shouldBe (if stored then before + 1 else before)
      cluster.fatalErrors shouldBe empty

  // ---- An old master ----

  /** A cluster of three of which nodes 0 to 2 are the old machines and 3 and 4 the new ones, neither knowing the
    * others.
    * The old master, cut off from the new nodes but not from Aspen, believes in its mastership for as long as it can:
    * its next heartbeat, which would tell it better, is a minute away, and to the new nodes its last one has expired
    */
  private def withOldMaster(body: TestCluster => Assertion) =
    withAspenCluster(5, settings = inMode(1), firstNodes = Some(1),
      seeds = Some(i => if i < 3 then 0 to 2 else 3 to 4), nodeSettings = i =>
        if i < 3 then
          settings("aspen.cluster_state.heartbeat_frequency" -> "60s", "discovery.seed_providers" -> "file")
        else
          settings("discovery.initial_state_timeout" -> "0s")): cluster =>
      // They join a master there is: were the three to stand against each other, and one deposed after its first
      // heartbeat, none would stand again for two minutes
      cluster.startNodes(1 to 2)
      body(cluster)

  /** Loses the others, and returns the old master, which then has every shard */
  private def loseOthers(cluster: TestCluster): Int =
    val old = cluster.master
    for i <- (0 until 3).filter(_ != old) do
      cluster.crashNode(i)
      cluster.wipeNode(i)
    awaitPrimaries(cluster, old)
    masterOf(cluster, old) shouldBe Some(cluster.nodeId(old))
    old

  /** As `note`, but as a task of the master `node` itself: it ends when the publication of the state does. (A settings
    * request that one node both publishes and acknowledges is answered twice if the commit check fails, which
    * Elasticsearch asserts it is not)
    */
  private def submitNote(cluster: TestCluster, node: Int, value: String): Future[Unit] =
    val done = Promise[Unit]()
    cluster.clusterService(node).submitUnbatchedStateUpdateTask("a note", new ClusterStateUpdateTask:
      override def execute(state: ClusterState): ClusterState =
        ClusterState.builder(state).metadata(Metadata.builder(state.metadata).persistentSettings(
          Settings.builder().put(state.metadata.persistentSettings).put(Note, value).build())).build()
      override def onFailure(e: Exception): Unit = done.tryFailure(e): Unit
      override def clusterStateProcessed(before: ClusterState, after: ClusterState): Unit = done.trySuccess(()): Unit)
    done.future

  /** Whether the transaction that this thread is about to start is one of lucene-aspen's that take or release a lock */
  private def takesLock: Boolean =
    Thread.currentThread.getStackTrace.exists(_.getClassName.startsWith(Fence))

  /** Waits until node `node`, one of the new ones, has one as its master, and that master's metadata */
  private def awaitNewMaster(cluster: TestCluster, node: Int, old: Int): Assertion =
    eventually(30.seconds)(masterOf(cluster, node).exists(_ != cluster.nodeId(old)) && recovered(cluster, node))
      .shouldBe(true)

  /** The new nodes become reachable for the old master, which then follows theirs, with its own ID */
  private def rejoin(cluster: TestCluster, old: Int, id: String): Assertion =
    val config = cluster.home(old).resolve("config")
    Files.createDirectories(config)
    Files.write(config.resolve(FileBasedSeedHostsProvider.UNICAST_HOSTS_FILE),
      cluster.running.filter(_ != old).map(cluster.address).asJava)
    val others = cluster.running.filter(_ != old)
    val master = masterOf(cluster, others.head)
    master should not be empty
    eventually(60.seconds)(masterOf(cluster, old) == master) shouldBe true
    cluster.awaitCluster()
    masterOf(cluster, others.head) shouldBe master
    cluster.nodeId(old) shouldBe id
    cluster.state(others.head).nodes.nodeExists(id) shouldBe true
    cluster.state(old).metadata.clusterUUID shouldBe cluster.state(others.head).metadata.clusterUUID

  atest("an old master writes no state once there is a new one, keeps what it acknowledged, and rejoins as a follower"):
    withOldMaster: cluster =>
      create(cluster, "docs", settings("index.number_of_shards" -> 2))
      note(cluster, 0, "acknowledged") shouldBe true
      val old = loseOthers(cluster)
      val id = cluster.nodeId(old)
      def write(node: Int, doc: String, within: FiniteDuration) =
        cluster.client(node).prepareIndex("docs").setId(doc).setSource("n", 1)
          .setTimeout(TestCluster.timeValue(within)).get(TestCluster.timeValue(within * 2))
      def found(doc: String): Boolean = cluster.client(3).prepareGet("docs", doc).get(timeout).isExists
      write(old, "early", 10.seconds)
      // The new nodes have a master, but no shard yet
      val opens = TestAspenSystems.holdOpens(cluster.systemId.get)
      try
        cluster.startNodes(3 to 4, await = false)
        awaitNewMaster(cluster, 3, old)
        noted(cluster, 3) shouldBe "acknowledged"
        val term = cluster.state(3).term
        masterOf(cluster, old) shouldBe Some(id)
        cluster.state(old).term should be < term
        // It still holds the shards' locks, so what it acknowledges now is to be kept
        write(old, "late", 10.seconds)

        note(cluster, old, "refused", 3.seconds) shouldBe false
        eventually(30.seconds)(masterOf(cluster, old).isEmpty) shouldBe true
        noted(cluster, old) shouldBe "acknowledged"
        noted(cluster, 3) shouldBe "acknowledged"
        cluster.state(3).term shouldBe term
      finally opens.release()
      awaitPrimaries(cluster, 3)
      found("early") shouldBe true
      found("late") shouldBe true
      intercept[Exception](write(old, "refused", 1.second))
      write(3, "new", 10.seconds)
      note(cluster, 3, "new") shouldBe true
      rejoin(cluster, old, id)
      noted(cluster, old) shouldBe "new"
      Seq("early", "late", "new", "refused").map(found) shouldBe Seq(true, true, true, false)
      write(old, "follower", 10.seconds)
      found("follower") shouldBe true
      note(cluster, old, "follower") shouldBe true
      cluster.fatalErrors shouldBe empty

  atest("an old master that goes on indexing is refused once a new primary has its shard, and nothing acknowledged " +
      "is lost"):
    withOldMaster: cluster =>
      create(cluster, "docs", settings("index.number_of_shards" -> 2))
      val old = loseOthers(cluster)
      val id = cluster.nodeId(old)
      indexing(cluster, "docs", old, stopOnFailure = false): indexer =>
        indexer.await(10)
        cluster.startNodes(3 to 4, await = false)
        awaitNewMaster(cluster, 3, old)
        awaitPrimaries(cluster, 3)
        val primaries = cluster.state(3).routingTable(ProjectId.DEFAULT).index("docs").shardsWithState(
          ShardRoutingState.STARTED).asScala.map(_.currentNodeId).toSet
        primaries.subsetOf(Set(cluster.nodeId(3), cluster.nodeId(4))) shouldBe true
        // Its shards' failure is a change of state, which it cannot store
        eventually(30.seconds)(masterOf(cluster, old).isEmpty) shouldBe true
        val acked = indexer.acked.asScala.toSeq
        eventually(2.seconds)(indexer.acked.size > acked.size) shouldBe false
        cluster.client(3).admin().indices().prepareRefresh("docs").get()
        val response = cluster.client(3).prepareSearch("docs").setQuery(QueryBuilders.idsQuery().addIds(acked*))
          .setSize(0).setTrackTotalHits(true).get()
        try response.getHits.getTotalHits.value() shouldBe acked.size
        finally response.decRef()
        info(s"${acked.size} documents acknowledged by the old master")
        rejoin(cluster, old, id)
        indexer.await(10)
        indexer.verify()
      cluster.fatalErrors shouldBe empty

  atest("a state that the old master stores while a new one takes over, too late to announce it, is not lost"):
    withOldMaster: cluster =>
      note(cluster, 0, "announced") shouldBe true
      val old = loseOthers(cluster)
      val before = termRecord(cluster).term
      // The new master, its term granted, stops just before it takes the state's lock: by then it has opened the state
      // index, and could have read the state. The old one can store a state until then, but its term is over, so it
      // announces it to nobody
      val (reached, go) = (Promise[Long](), Promise[Unit]())
      val record = openTermRecord(cluster)
      TestAspenSystems.beforeTransactions(cluster.systemId.get, cluster.nodeName(3)): () =>
        given ExecutionContext = executionContext
        if takesLock then
          record.read().flatMap: state =>
            reached.trySuccess(state.term)
            go.future
        else
          Future.unit
      cluster.startNode(3, await = false)
      try
        val granted = Await.result(reached.future, 30.seconds)
        granted should be > before
        val stored = submitNote(cluster, old, "stored")
        val e = intercept[Exception](Await.result(stored, 30.seconds))
        // Stored, but then not committed: the check of the term record comes after the write
        Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n") should
          include(s"the current term is $granted")
        eventually(30.seconds)(masterOf(cluster, old).isEmpty) shouldBe true
        noted(cluster, old) shouldBe "announced"
        go.success(())
        awaitNewMaster(cluster, 3, old)
        noted(cluster, 3) shouldBe "stored"
        // In the election that the old master's write came into, not a later one
        cluster.state(3).term shouldBe granted
      finally go.trySuccess(())
      cluster.fatalErrors shouldBe empty
