package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.common.network.TxPrepare
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import org.apache.logging.log4j.{Level, LogManager}
import org.elasticsearch.cluster.NodeConnectionsService
import org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService
import org.elasticsearch.cluster.coordination.{ClusterFormationFailureHelper, Coordinator}
import org.elasticsearch.cluster.service.MasterService
import org.elasticsearch.common.logging.Loggers
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.gateway.PersistedClusterStateService
import org.scalatest.Assertion

import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.*

/** Whole clusters that keep their state in Aspen (`aspen.cluster_state.enabled`): real nodes, with Elasticsearch's
  * `Coordinator`, and no `cluster.initial_master_nodes`
  */
class AspenClusterStateSuite extends AspenElasticsearchSuite:
  private val Outage = "(outage)"

  // What nodes without a master, or without Aspen, log
  List(classOf[ClusterFormationFailureHelper], classOf[StoreHeartbeatService], classOf[AspenNodeConnection],
    classOf[AspenHeartbeatStore], classOf[AspenStateTenure], classOf[Coordinator], classOf[MasterService],
    classOf[NodeConnectionsService]).foreach: c =>
      Loggers.setLevel(LogManager.getLogger(c), Level.OFF)

  /** What an outage leaves undecided ends soon, and only in these tests */
  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    if name.contains(Outage) then
      TestNetwork.HostOptions(transactionHorizon = 3.seconds, driveHeartbeat = Some(50.millis))
    else
      testHostOptions

  override def subFixtureTeardown(): Unit = restoreAspen()

  private val Heartbeat = 3.seconds

  private def inMode: Settings = Settings.builder()
    .put("aspen.cluster_state.enabled", true)
    .put("aspen.cluster_state.heartbeat_frequency", s"${Heartbeat.toSeconds}s")
    .build()

  /** After `n` more transactions Aspen stops answering the connected nodes: what they or its stores send is lost */
  private def silenceAspenAfter(n: Int): Unit =
    val passed = ConcurrentHashMap.newKeySet[TransactionId]()
    @volatile var silent = n == 0
    net.dropClientRequest = _ => silent
    net.dropClientResponse = _ => silent
    net.dropTxMessage = m =>
      m match
        case p: TxPrepare if p.fromClient && !silent && !passed.contains(p.transactionId) =>
          if passed.size == n then
            silent = true
          else
            passed.add(p.transactionId)
        case _ => ()
      silent

  private def restoreAspen(): Unit =
    net.dropTxMessage = _ => false
    net.dropClientResponse = _ => false
    net.dropClientRequest = _ => false

  /** Stores `value` in the cluster state, as a setting nothing depends on */
  private def put(cluster: TestCluster, value: String): Unit =
    val timeout = TestCluster.timeValue(TestCluster.Timeout)
    cluster.client(cluster.running.head).admin().cluster().prepareUpdateSettings(timeout, timeout)
      .setPersistentSettings(Settings.builder().put("cluster.metadata.note", value)).get().isAcknowledged shouldBe true

  private def noted(cluster: TestCluster, i: Int): String =
    cluster.state(i).metadata.persistentSettings.get("cluster.metadata.note")

  /** One master, which the record names, known to every node, and the only voter; nobody's process ended */
  private def assertFormed(cluster: TestCluster, nodes: Int): Assertion =
    val master = cluster.nodeId(cluster.master)
    val state = cluster.state(cluster.master)
    cluster.running.size shouldBe nodes
    state.nodes.size shouldBe nodes
    cluster.running.map(cluster.state(_).nodes.getMasterNodeId).toSet shouldBe Set(master)
    state.getLastCommittedConfiguration.getNodeIds should contain only master
    val r = termRecord(cluster)
    (r.term, r.owner) shouldBe (state.term, master)
    cluster.fatalErrors shouldBe empty

  for nodes <- List(1, 3) do
    atest(s"$nodes nodes form a cluster, whose state is only in Aspen"):
      val start = System.nanoTime
      withAspenCluster(nodes, settings = inMode): cluster =>
        val took = (System.nanoTime - start).nanos
        info(s"formed after ${took.toMillis} ms, at term ${termRecord(cluster).term}")
        assertFormed(cluster, nodes)
        cluster.state().metadata.clusterUUIDCommitted shouldBe true
        put(cluster, "kept")
        cluster.running.foreach: i =>
          PersistedClusterStateService.nodeMetadata(cluster.node(i).getNodeEnvironment.nodeDataPaths()*) shouldBe null
        create(cluster, "docs", aspenIndex(1))
        indexDocs(cluster, "docs", 0 until 10)
        count(cluster, "docs") shouldBe 10

  atest("one survivor of three takes over, with everything acknowledged"):
    withAspenCluster(3, settings = inMode): cluster =>
      create(cluster, "docs", aspenIndex(2))
      indexDocs(cluster, "docs", 0 until 20)
      put(cluster, "kept")
      val uuid = cluster.state().metadata.clusterUUID
      val term = termRecord(cluster).term
      val old = cluster.master
      val survivor = (0 until 3).find(_ != old).get
      val start = System.nanoTime
      cluster.crashNode((0 until 3).find(i => i != old && i != survivor).get, await = false)
      cluster.crashNode(old, await = false)
      eventually(60.seconds)(cluster.state().nodes.getMasterNodeId == cluster.nodeId(survivor)) shouldBe true
      val took = (System.nanoTime - start).nanos
      cluster.awaitCluster()
      info(s"taken over after ${took.toMillis} ms, terms $term to ${termRecord(cluster).term}")
      assertFormed(cluster, 1)
      termRecord(cluster).term should be > term
      cluster.state().metadata.clusterUUID shouldBe uuid
      noted(cluster, survivor) shouldBe "kept"
      cluster.waitForGreen("docs")
      count(cluster, "docs") shouldBe 20

  atest("two survivors of three agree on the next master, and a new machine takes the third's place"):
    withAspenCluster(3, settings = inMode): cluster =>
      val term = termRecord(cluster).term
      val lost = cluster.master
      val old = cluster.nodeId(lost)
      val start = System.nanoTime
      cluster.crashNode(lost, await = false)
      eventually(60.seconds):
        cluster.running.map(cluster.state(_).nodes.getMasterNodeId).distinct match
          case Seq(id) => id != null && id != old
          case _ => false
      .shouldBe(true)
      val took = (System.nanoTime - start).nanos
      info(s"taken over after ${took.toMillis} ms, terms $term to ${termRecord(cluster).term}")
      cluster.awaitCluster()
      assertFormed(cluster, 2)
      cluster.wipeNode(lost)
      cluster.startNode(lost)
      cluster.nodeId(lost) should not be old
      assertFormed(cluster, 3)

  atest("a master that restarts is not elected again without its state, and the other nodes' shards stay"):
    withAspenCluster(3, settings = inMode): cluster =>
      create(cluster, "docs", aspenIndex(6))
      cluster.waitForGreen("docs")
      indexDocs(cluster, "docs", 0 until 20)
      val old = cluster.master
      val oldId = cluster.nodeId(old)
      val before = shardsOf(cluster, "docs").filter(_.currentNodeId != oldId).map(_.allocationId.getId).toSet
      before should not be empty
      cluster.stopNode(old, await = false)
      // Back before its last heartbeat expires
      cluster.startNode(old)
      cluster.awaitCluster()
      cluster.master should not be old
      assertFormed(cluster, 3)
      cluster.waitForGreen("docs")
      // The restarted node's shards have moved to the others, whose own are the same copies as before
      before.diff(shardsOf(cluster, "docs").map(_.allocationId.getId).toSet) shouldBe empty
      count(cluster, "docs") shouldBe 20

  atest("a full restart keeps the cluster and the node IDs"):
    withAspenCluster(3, settings = inMode): cluster =>
      create(cluster, "docs", aspenIndex(2))
      indexDocs(cluster, "docs", 0 until 20)
      put(cluster, "kept")
      val uuid = cluster.state().metadata.clusterUUID
      val ids = cluster.running.map(cluster.nodeId)
      val term = termRecord(cluster).term
      val index = cluster.indexUUID("docs")
      cluster.running.foreach(cluster.stopNode(_, await = false))
      cluster.startNodes(0 until 3)
      cluster.awaitCluster()
      assertFormed(cluster, 3)
      cluster.state().metadata.clusterUUID shouldBe uuid
      cluster.running.map(cluster.nodeId) shouldBe ids
      termRecord(cluster).term should be > term
      cluster.running.foreach(noted(cluster, _) shouldBe "kept")
      cluster.indexUUID("docs") shouldBe index
      cluster.waitForGreen("docs")
      count(cluster, "docs") shouldBe 20

  atest("nodes start while Aspen is unreachable, and elect a master once it returns"):
    withAspenCluster(3, settings = inMode, reachable = false, await = false,
        nodeSettings = _ => Settings.builder().put("discovery.initial_state_timeout", "0s").build()): cluster =>
      val system = cluster.systemId.get
      // Past the attempt each node makes at its start: these are its elections'
      eventually(30.seconds)(cluster.running.forall(i =>
        TestAspenSystems.connectionsRefused(system, cluster.nodeName(i)) >= 3)) shouldBe true
      cluster.running.foreach(cluster.state(_).nodes.getMasterNodeId shouldBe null)
      TestAspenSystems.setReachable(system, true)
      cluster.awaitCluster()
      assertFormed(cluster, 3)

  // The outage stops the write of a segment, then the commit that follows, whose outcome is then unknown
  for transactions <- 0 to 1 do
    atest(s"an outage during a publication, $transactions transactions into it, ends no process, and the " +
        s"cluster goes on once it is over $Outage"):
      withAspenCluster(3, options = clusterOptions().copy(ioTimeout = 5.seconds), settings = inMode): cluster =>
        put(cluster, "before")
        val uuid = cluster.state().metadata.clusterUUID
        silenceAspenAfter(transactions)
        val timeout = TestCluster.timeValue(60.seconds)
        val update = cluster.client().admin().cluster().prepareUpdateSettings(timeout, timeout)
          .setPersistentSettings(Settings.builder().put("cluster.metadata.note", "during")).execute()
        // The master could not store the state, and stood down
        eventually(60.seconds)(cluster.running.forall(cluster.state(_).nodes.getMasterNodeId == null)) shouldBe true
        cluster.running.foreach(noted(cluster, _) shouldBe "before")
        restoreAspen()
        cluster.awaitCluster(60.seconds)
        // The update may have been stored or not
        scala.util.Try(update.actionGet(timeout))
        put(cluster, "after")
        assertFormed(cluster, 3)
        cluster.state().metadata.clusterUUID shouldBe uuid
        cluster.running.map(noted(cluster, _)).distinct shouldBe Seq("after")
