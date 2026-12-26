package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.cluster.routing.{RecoverySource, RoutingNode, ShardRouting}
import org.elasticsearch.cluster.routing.allocation.RoutingAllocation
import org.elasticsearch.cluster.routing.allocation.decider.{AllocationDecider, Decision}

/** Places the copies of separated indices (`AspenStoreSettings.isSeparated`) by each node's `aspen.node.copies`:
  * primaries only on nodes taking `index` or `all`, search replicas only on nodes taking `search` or `all`. It is
  * strict: a copy with no node to take it stays unassigned, one on a node that no longer takes it moves away, and a
  * node replacement (a `REPLACE` shutdown), which overrides most deciders, does not override it. Every
  * other index ignores the setting.
  *
  * The one exception is a shrink's new primary, which Elasticsearch must start on a node holding a copy of every source
  * shard: ILM gathers them without asking this decider, so that may be a `search` node. It may start there, and as it
  * may not remain, it then moves, copy-free, to a node taking primaries.
  *
  * While a primary is on a `search` node, no replica of it may be allocated there. Elasticsearch's own same-shard rule
  * says so already of the cluster as it is, but its desired balance is computed on a simulated one, where the primary
  * has moved off and the replica has taken its place; and a desired balance is only a set of nodes for each shard,
  * whichever copy each is for. The primary would then be on a desired node, so never moved, and the replica never
  * allocated. Judged by the cluster as it is, the desired balance leaves the node out until the primary has gone.
  * The master decides, so it reads each node's value from the attribute the node
  * publishes (`AspenNodeSettings.copiesAttribute`)
  */
final class AspenCopiesDecider extends AllocationDecider:
  override def canAllocate(shard: ShardRouting, node: RoutingNode, allocation: RoutingAllocation): Decision =
    if AspenCopiesDecider.startsFromLocalShards(shard) then
      Decision.ALWAYS
    else if AspenCopiesDecider.awaitsPrimary(shard, node, allocation) then
      allocation.decision(Decision.NO, AspenCopiesDecider.Name, AspenCopiesDecider.AwaitsPrimary)
    else
      decide(allocation.metadata.indexMetadata(shard.index), shard, node, allocation)

  override def canRemain(index: IndexMetadata, shard: ShardRouting, node: RoutingNode,
                         allocation: RoutingAllocation): Decision =
    decide(index, shard, node, allocation)

  override def canForceAllocateDuringReplace(shard: ShardRouting, node: RoutingNode,
                                             allocation: RoutingAllocation): Decision =
    canAllocate(shard, node, allocation)

  /** Looks at the index only if the node does not take every such copy: this runs for each shard and node */
  private def decide(index: => IndexMetadata, shard: ShardRouting, node: RoutingNode,
                     allocation: RoutingAllocation): Decision =
    val copies = Option(node.node.getAttributes.get(AspenNodeSettings.CopiesAttribute))
    if AspenCopiesDecider.allowed(shard.primary, copies) || !AspenStoreSettings.isSeparated(index.getSettings) then
      Decision.ALWAYS
    else
      val taken = copies.getOrElse("all")
      allocation.decision(Decision.NO, AspenCopiesDecider.Name, AspenCopiesDecider.Refusal, taken, taken,
        if shard.primary then "primary" else "search replica")

object AspenCopiesDecider:
  /** Whether `shard` is a primary yet to start from another index's shards on its node, as a shrink's is */
  private def startsFromLocalShards(shard: ShardRouting): Boolean =
    shard.primary && shard.unassigned && shard.recoverySource.getType == RecoverySource.Type.LOCAL_SHARDS

  /** Whether `shard` is a separated index's replica and `node` a `search` node its primary is on in the cluster state
    * (`allocation`'s own routing may be a simulation's)
    */
  private def awaitsPrimary(shard: ShardRouting, node: RoutingNode, allocation: RoutingAllocation): Boolean =
    !shard.primary && node.node.getAttributes.get(AspenNodeSettings.CopiesAttribute) == "search" && {
      val state = allocation.getClusterState
      val index = state.globalRoutingTable.indexRouting(state.metadata, shard.index)
      val table = if index.isPresent then Option(index.get.shard(shard.id)) else None
      table.flatMap(t => Option(t.primaryShard)).exists(_.currentNodeId == node.nodeId) &&
        AspenStoreSettings.isSeparated(allocation.metadata.indexMetadata(shard.index).getSettings)
    }

  private val AwaitsPrimary = "this node takes only search replicas of indices with " +
    "[index.aspen.primary_searchable: false], and the shard's primary is still on it: the replica waits for it to move"

  /** The decider's label in allocation explanations */
  val Name = "aspen_copies"

  private val Refusal = "this node takes only [%s] copies of indices with [index.aspen.primary_searchable: false] " +
    "([aspen.node.copies: %s]), and this copy is a [%s]"

  /** Whether a node publishing `copies` (`None`: it publishes nothing, so takes all) takes a separated index's primary
    * or, when `primary` is false, its search replica
    */
  def allowed(primary: Boolean, copies: Option[String]): Boolean =
    copies match
      case Some("index") => primary
      case Some("search") => !primary
      case _ => true
