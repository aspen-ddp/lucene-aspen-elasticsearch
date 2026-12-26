package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.{ClusterInfo, ClusterName, ClusterState}
import org.elasticsearch.cluster.metadata.{IndexMetadata, Metadata}
import org.elasticsearch.cluster.node.{DiscoveryNode, DiscoveryNodeRole, DiscoveryNodes, VersionInformation}
import org.elasticsearch.cluster.routing.{IndexRoutingTable, RecoveryPriority, RecoverySource, RoutingNode,
  RoutingTable, ShardRouting, UnassignedInfo}
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation
import org.elasticsearch.cluster.routing.allocation.decider.{AllocationDeciders, Decision}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.common.transport.TransportAddress
import org.elasticsearch.index.IndexVersion
import org.elasticsearch.index.shard.ShardId
import org.elasticsearch.snapshots.SnapshotShardSizeInfo
import org.scalatest.funsuite.AnyFunSuite

import java.net.InetAddress
import scala.jdk.CollectionConverters.*

/** Which copies of which indices each kind of node takes. The decider on a cluster is `AspenPlacementSuite`'s */
class AspenCopiesDeciderSuite extends AnyFunSuite:
  EsLogging.ensure()

  /** What a node publishes, whether it takes a separated index's primary, and whether its replica */
  private val table = Seq((None, true, true), (Some("all"), true, true), (Some("index"), true, false),
    (Some("search"), false, true))

  private def index(name: String, extra: (String, Boolean)*): IndexMetadata =
    val b = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
      .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
    extra.foreach((k, v) => b.put(k, v))
    IndexMetadata.builder(name).settings(b).build()

  private val separated = index("separated", "index.aspen.enabled" -> true, "index.aspen.primary_searchable" -> false)
  private val others = Seq(index("aspen", "index.aspen.enabled" -> true), index("plain"))

  private def nodeId(copies: Option[String]): String = s"node-${copies.getOrElse("unset")}"

  /** A cluster of `table`'s nodes and the three indices, explaining its decisions */
  private val allocation: RoutingAllocation = allocationWith(None)

  /** `allocation`, with `separated`'s primary started on node `primaryOn` if given */
  private def allocationWith(primaryOn: Option[String]): RoutingAllocation =
    val nodes = DiscoveryNodes.builder()
    for ((copies, _, _), i) <- table.zipWithIndex do
      nodes.add(new DiscoveryNode(nodeId(copies), nodeId(copies),
        new TransportAddress(InetAddress.getLoopbackAddress, 9300 + i),
        copies.map(AspenNodeSettings.CopiesAttribute -> _).toMap.asJava, DiscoveryNodeRole.roles(),
        VersionInformation.CURRENT))
    val metadata = Metadata.builder()
    (separated +: others).foreach(metadata.put(_, false))
    val state = ClusterState.builder(ClusterName.DEFAULT).metadata(metadata).nodes(nodes)
    primaryOn.foreach: id =>
      val started = copy(separated, primary = true).initialize(id, null, 0L).moveToStarted(0L)
      state.routingTable(RoutingTable.builder().add(IndexRoutingTable.builder(separated.getIndex).addShard(started)))
    val a = RoutingAllocation.immutable(new AllocationDeciders(java.util.List.of()), state.build(),
      ClusterInfo.EMPTY, SnapshotShardSizeInfo.EMPTY, 0L)
    a.debugDecision(true)
    a

  private def copy(md: IndexMetadata, primary: Boolean): ShardRouting =
    ShardRouting.newUnassigned(new ShardId(md.getIndex, 0), primary,
      if primary then RecoverySource.EmptyStoreRecoverySource.INSTANCE else RecoverySource.PeerRecoverySource.INSTANCE,
      new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"),
      if primary then AspenRoleStrategy.newEmptyRole(0, md) else AspenRoleStrategy.newReplicaRole(md),
      RecoveryPriority.UNASSIGNED_EXPECTED)

  /** Each question the decider answers about a copy and a node, by name */
  private def decisions(md: IndexMetadata, primary: Boolean, copies: Option[String]): Map[String, Decision] =
    val decider = AspenCopiesDecider()
    val node: RoutingNode = allocation.routingNodes.node(nodeId(copies))
    val shard = copy(md, primary)
    Map("canAllocate" -> decider.canAllocate(shard, node, allocation),
      "canRemain" -> decider.canRemain(md, shard, node, allocation),
      "canForceAllocateDuringReplace" -> decider.canForceAllocateDuringReplace(shard, node, allocation))

  test("an index node takes a separated index's primaries, a search node its replicas, and any other node both"):
    for
      (copies, takesPrimary, takesReplica) <- table
      (primary, takes) <- Seq(true -> takesPrimary, false -> takesReplica)
      (question, decision) <- decisions(separated, primary, copies)
    do
      withClue(s"$question, primary $primary, on a node publishing $copies: "):
        assert((decision.`type` != Decision.Type.NO) == takes)
        if !takes then
          val why = decision.getExplanation
          assert(why.contains(s"aspen.node.copies: ${copies.get}") && why.contains("index.aspen.primary_searchable") &&
            why.contains(if primary then "[primary]" else "[search replica]"), why)
          assert(decision.label == AspenCopiesDecider.Name)

  test("every node takes every copy of an index that is not separated"):
    for md <- others; (copies, _, _) <- table; primary <- Seq(true, false); (q, d) <- decisions(md, primary, copies) do
      assert(d.`type` != Decision.Type.NO, s"$q, ${md.getIndex.getName}, primary $primary, $copies")

  test("a separated index's primary recovering from local shards (a shrink's) may start on a search node, not stay"):
    val decider = AspenCopiesDecider()
    val node = allocation.routingNodes.node(nodeId(Some("search")))
    def primary(source: RecoverySource): ShardRouting =
      ShardRouting.newUnassigned(new ShardId(separated.getIndex, 0), true, source,
        new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"), AspenRoleStrategy.newEmptyRole(0, separated),
        RecoveryPriority.UNASSIGNED_EXPECTED)
    val shrunk = primary(RecoverySource.LocalShardsRecoverySource.INSTANCE)
    assert(decider.canAllocate(shrunk, node, allocation).`type` != Decision.Type.NO)
    val initializing = shrunk.initialize(node.nodeId, null, 0L)
    assert(decider.canRemain(separated, initializing, node, allocation).`type` == Decision.Type.NO)
    val started = initializing.moveToStarted(0L)
    assert(decider.canRemain(separated, started, node, allocation).`type` == Decision.Type.NO)
    assert(decider.canAllocate(started, node, allocation).`type` == Decision.Type.NO)
    for source <- Seq(RecoverySource.EmptyStoreRecoverySource.INSTANCE,
        RecoverySource.ExistingStoreRecoverySource.INSTANCE) do
      assert(decider.canAllocate(primary(source), node, allocation).`type` == Decision.Type.NO, source)

  test("a separated index's replica waits for its primary to leave a search node"):
    val decider = AspenCopiesDecider()
    val replica = copy(separated, primary = false)
    def onto(copies: Option[String], primaryOn: Option[String]): Decision =
      val a = allocationWith(primaryOn.map(c => nodeId(Some(c))))
      decider.canAllocate(replica, a.routingNodes.node(nodeId(copies)), a)
    assert(onto(Some("search"), Some("search")).`type` == Decision.Type.NO)
    assert(onto(Some("search"), Some("index")).`type` != Decision.Type.NO)
    assert(onto(Some("search"), None).`type` != Decision.Type.NO)
    assert(onto(Some("all"), Some("search")).`type` != Decision.Type.NO)
    // A primary may stay on a node that takes every copy: Elasticsearch's same-shard rule is enough there
    assert(onto(Some("all"), Some("all")).`type` != Decision.Type.NO)
