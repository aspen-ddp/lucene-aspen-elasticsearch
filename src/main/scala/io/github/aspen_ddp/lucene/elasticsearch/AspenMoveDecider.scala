package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.routing.allocation.RoutingAllocation
import org.elasticsearch.cluster.routing.allocation.decider.{AllocationDecider, Decision}
import org.elasticsearch.cluster.routing.{RoutingNode, ShardRouting}

/** Refuses moving a started shard of an `index.aspen.enabled` index until copy-free relocation (stage 3): a relocation
  * target opens the same Aspen index as a primary at the same term and takes `write.lock` from the source, failing it
  * mid-hand-off. Rebalancing is refused, and allocating a started shard to any node (an exclusion filter's or a reroute
  * `move`'s target, a node replacement's forced move); the shard may remain where it is. Unassigned shards are not
  * affected: a lost or restarted node's shards are placed at once (`AspenShardsAllocator`)
  */
final class AspenMoveDecider extends AllocationDecider:
  override def canRebalance(shardRouting: ShardRouting, allocation: RoutingAllocation): Decision =
    if AspenMoveDecider.isAspen(shardRouting, allocation) then
      allocation.decision(Decision.NO, AspenMoveDecider.Name, AspenMoveDecider.Message)
    else
      Decision.ALWAYS

  override def canAllocate(shardRouting: ShardRouting, node: RoutingNode, allocation: RoutingAllocation): Decision =
    refuseMove(shardRouting, allocation)

  override def canForceAllocateDuringReplace(shardRouting: ShardRouting, node: RoutingNode,
                                             allocation: RoutingAllocation): Decision =
    refuseMove(shardRouting, allocation)

  private def refuseMove(shardRouting: ShardRouting, allocation: RoutingAllocation): Decision =
    if shardRouting.started && AspenMoveDecider.isAspen(shardRouting, allocation) then
      allocation.decision(Decision.NO, AspenMoveDecider.Name, AspenMoveDecider.Message)
    else
      allocation.decision(Decision.YES, AspenMoveDecider.Name, "the shard is not a started shard of an Aspen index")

object AspenMoveDecider:
  val Name = "aspen_move"

  val Message = "shards of index.aspen.enabled indices cannot be moved until copy-free relocation (stage 3)"

  private def isAspen(shardRouting: ShardRouting, allocation: RoutingAllocation): Boolean =
    // findIndex: a shard of an index deleted meanwhile has no metadata, and is no Aspen shard to protect
    allocation.metadata().findIndex(shardRouting.index()).map(md => AspenStoreSettings.Enabled.get(md.getSettings))
      .orElse(false)
