package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.eventually
import org.apache.logging.log4j.{Level, LogManager}
import org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService
import org.elasticsearch.cluster.coordination.{ClusterFormationFailureHelper, Coordinator, JoinHelper,
  JoinRequest}
import org.elasticsearch.cluster.node.{DiscoveryNode, DiscoveryNodes, VersionInformation}
import org.elasticsearch.cluster.{ClusterName, ClusterState}
import org.elasticsearch.common.logging.Loggers
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.common.transport.TransportAddress
import org.elasticsearch.core.TimeValue
import org.elasticsearch.test.transport.MockTransportService
import org.elasticsearch.threadpool.ThreadPool
import org.elasticsearch.transport.TransportService

import java.net.InetAddress
import java.nio.file.{Files, Path}
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** What the cluster state mode refuses, on real nodes: node settings it cannot work with, a data path of the other kind
  * of cluster, and a cluster of nodes of both kinds. A refusal says which setting is wrong and what to do, and leaves
  * the node's files as they were
  */
class AspenClusterStateGuardsSuite extends AspenElasticsearchSuite:
  // What nodes that cannot join, or cannot reach Aspen, log
  List(classOf[ClusterFormationFailureHelper], classOf[StoreHeartbeatService], classOf[AspenNodeConnection]).foreach:
    c => Loggers.setLevel(LogManager.getLogger(c), Level.OFF)

  private val Enabled = "aspen.cluster_state.enabled"

  private def mode(on: Boolean): Settings = Settings.builder().put(Enabled, on).build()

  /** The mode, with heartbeats that expire soon */
  private val on = Settings.builder().put(mode(true)).put("aspen.cluster_state.heartbeat_frequency", "3s").build()

  // ---- Settings ----

  private def refused(setting: String, value: String)(expected: String*): Unit =
    atest(s"the mode with $setting: \"$value\" does not start"):
      withAspenCluster(1, settings = on, firstNodes = Some(0), await = false,
          nodeSettings = _ => Settings.builder().put(setting, value).build()): cluster =>
        val e = intercept[IllegalArgumentException](cluster.startNode(0))
        (Enabled +: expected).foreach(e.getMessage should include(_))
        // Refused before the node left anything of the mode
        Files.exists(cluster.home(0).resolve("data").resolve("_state")) shouldBe false

  refused("aspen.client.config", "")("aspen.client.config")
  refused("aspen.index.metadata_allocator", "")("aspen.index.metadata_allocator")
  refused("aspen.index.content_allocator", "")("aspen.index.content_allocator")
  refused("node.roles", "master,voting_only")("voting_only", "node.roles")
  refused("cluster.system_indices.auto_expand_replicas", "0-1")("cluster.system_indices.auto_expand_replicas")
  refused("node.attr.aspen_cluster_state", "true")("node.attr.aspen_cluster_state")

  test("without the mode, none of its settings is asked for, and nothing is published"):
    val s = Settings.builder().put("cluster.system_indices.auto_expand_replicas", "0-1")
      .putList("node.roles", "master", "voting_only").build()
    AspenClusterStateGuards.checkSettings(s)
    assert(new AspenPlugin(s).additionalSettings.isEmpty)

  test("the mode is published as a node attribute, beside aspen.node.copies"):
    val s = Settings.builder().put(mode(true)).put("aspen.node.copies", "index").build()
    val published = new AspenPlugin(s).additionalSettings
    assert(published.get("node.attr.aspen_cluster_state") == "true")
    assert(published.get("node.attr.aspen_copies") == "index")

  // ---- A data path of the other kind ----

  /** Every file under `dir` and its content, but for what a node's start itself touches: its lock */
  private def files(dir: Path): Map[String, Seq[Byte]] =
    val walk = Files.walk(dir)
    try
      walk.iterator().asScala.filter(Files.isRegularFile(_)).filter(_.getFileName.toString != "node.lock")
        .map(f => dir.relativize(f).toString -> Files.readAllBytes(f).toSeq).toMap
    finally walk.close()

  /** The node's vote for itself reaches it half a second late: long after the others' */
  private def holdOwnVote(transport: TransportService): Unit =
    transport.asInstanceOf[MockTransportService].addRequestHandlingBehavior[JoinRequest](JoinHelper.JOIN_ACTION_NAME,
      (handler, request, channel, task) =>
        if request.getSourceNode == transport.getLocalNode then
          val pool = transport.getThreadPool
          pool.schedule(() => handler.messageReceived(request, channel, task), TimeValue.timeValueMillis(500),
            pool.executor(ThreadPool.Names.CLUSTER_COORDINATION)): Unit
        else
          handler.messageReceived(request, channel, task))

  /** A node runs in one mode, is refused in the other, twice, and then goes on in the first as if nothing happened */
  private def switched(first: Boolean)(expected: String*): Future[org.scalatest.Assertion] =
    @volatile var enabled = first
    withAspenCluster(1, settings = if first then on else Settings.EMPTY,
        nodeSettings = _ => mode(enabled)): cluster =>
      val uuid = cluster.state().metadata.clusterUUID
      val id = cluster.nodeId(0)
      cluster.stopNode(0)
      val data = cluster.home(0).resolve("data")
      val before = files(data)
      before should not be empty
      enabled = !first
      for _ <- 1 to 2 do
        val e = intercept[IllegalStateException](cluster.startNode(0))
        (Enabled +: data.toString +: expected).foreach(e.getMessage should include(_))
      files(data) shouldBe before
      enabled = first
      cluster.startNode(0)
      cluster.state().metadata.clusterUUID shouldBe uuid
      cluster.nodeId(0) shouldBe id

  atest("a node with a cluster state of its own on disk does not start with the mode on"):
    switched(first = false)("empty data path")

  atest("a node that ran in the mode does not start with it off"):
    switched(first = true)("to true", "empty data path")

  // ---- Joins ----

  private def discoveryNode(name: String, inMode: Boolean): DiscoveryNode =
    new DiscoveryNode(name, name, new TransportAddress(InetAddress.getLoopbackAddress, 9300 + name.hashCode.abs % 1000),
      if inMode then java.util.Map.of("aspen_cluster_state", "true") else java.util.Map.of(),
      DiscoveryNode.getRolesFromSettings(Settings.EMPTY), VersionInformation.CURRENT)

  test("a join is valid only if the node and the master are of one kind, whatever the other nodes are"):
    def join(node: Boolean, master: Boolean): Unit =
      val others = List(true, false).map(m => discoveryNode(s"other-$m", m))
      val nodes = DiscoveryNodes.builder().add(discoveryNode("the-master", master)).masterNodeId("the-master")
      others.foreach(nodes.add)
      AspenClusterStateGuards.checkJoin(discoveryNode("the-node", node),
        ClusterState.builder(new ClusterName("c")).nodes(nodes).build())
    for same <- List(true, false) do
      join(same, same)
      val e = intercept[IllegalStateException](join(same, !same))
      List(Enabled, "the-node", "the-master", s"to ${!same}").foreach(e.getMessage should include(_))
    succeed

  /** Node 1, of the other kind than node 0's running cluster, keeps asking to join and is refused */
  private def joinRefused(cluster: Boolean): Future[org.scalatest.Assertion] =
    withAspenCluster(2, settings = if cluster then on else Settings.EMPTY, firstNodes = Some(1), nodeSettings = i =>
        if i == 0 then
          Settings.EMPTY
        else
          // Not master-eligible: it can only join
          Settings.builder().put(mode(!cluster)).putList("node.roles", "data")
            .put("discovery.initial_state_timeout", "0s").build()): c =>
      LogCapture(classOf[JoinHelper]): logged =>
        c.startNode(1, await = false)
        eventually(30.seconds):
          logged().exists(m => m.contains("failed to join") && m.contains(c.nodeId(1)))
        .shouldBe(true)
      eventually(2.seconds)(c.state(0).nodes.size != 1 || c.state(1).nodes.getMasterNodeId != null) shouldBe false
      c.fatalErrors shouldBe empty

  atest("a node without the mode cannot join a cluster in it"):
    joinRefused(cluster = true)

  atest("a node in the mode cannot join a cluster without it"):
    joinRefused(cluster = false)

  atest("a node without the mode, found by candidates in it before there is a master, never follows the one elected"):
    // Its answer to the candidate's election is a join that is not validated. It is in the new master's first state if
    // it is there before the candidate's own vote, which is held back
    withAspenCluster(3, settings = on, reachable = false, await = false,
      plugins = Seq(classOf[MockTransportService.TestPlugin]), nodeSettings = i =>
        val s = Settings.builder().put("discovery.initial_state_timeout", "0s")
          .put("cluster.follower_lag.timeout", "2s")
        (if i == 0 then s.put(mode(false)) else s).build()): cluster =>
      eventually(30.seconds):
        (1 to 2).forall: i =>
          cluster.node(i).injector().getInstance(classOf[Coordinator]).getFoundPeers.asScala
            .exists(_.getId == cluster.nodeId(0))
      .shouldBe(true)
      @volatile var inState = false
      for i <- 1 to 2 do
        cluster.clusterService(i).addListener: event =>
          if event.state.nodes.getMasterNodeId != null && event.state.nodes.nodeExists(cluster.nodeId(0)) then
            inState = true
        holdOwnVote(cluster.node(i).injector().getInstance(classOf[TransportService]))
      TestAspenSystems.setReachable(cluster.systemId.get, true)
      @volatile var followed = false
      cluster.clusterService(0).addListener: event =>
        if event.state.nodes.getMasterNodeId != null then
          followed = true
      eventually(30.seconds)(inState || followed) shouldBe true
      eventually(30.seconds):
        val nodes = cluster.state(1).nodes
        nodes.getMasterNodeId != null && nodes.size == 2 && !nodes.nodeExists(cluster.nodeId(0))
      .shouldBe(true)
      followed shouldBe false
      cluster.fatalErrors shouldBe empty
