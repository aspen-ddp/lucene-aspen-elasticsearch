package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.routing.allocation.RoutingAllocation
import org.elasticsearch.cluster.routing.allocation.decider.{AllocationDecider, Decision}
import org.elasticsearch.cluster.routing.{RoutingNode, ShardRouting}

/** Refuses moving a started primary of an `index.aspen.enabled` index until copy-free primary relocation (stage 3): a
  * relocation target opens the same Aspen index as a primary at the same term and takes `write.lock` from the source,
  * failing it mid-hand-off. Rebalancing is refused, and allocating a started primary to any node (an exclusion
  * filter's or a reroute `move`'s target, a node replacement's forced move); the primary may remain where it is.
  * Search replicas move freely: a relocating replica opens the index in place on its target, copying nothing
  * (`TransportAspenReplicaRecoveryAction`). Unassigned shards are not affected: a lost or restarted node's shards are
  * placed at once (`AspenShardsAllocator`)
  */
final class AspenMoveDecider extends AllocationDecider:
  override def canRebalance(shardRouting: ShardRouting, allocation: RoutingAllocation): Decision =
    if shardRouting.primary && AspenMoveDecider.isAspen(shardRouting, allocation) then
      allocation.decision(Decision.NO, AspenMoveDecider.Name, AspenMoveDecider.Message)
    else
      Decision.ALWAYS

  override def canAllocate(shardRouting: ShardRouting, node: RoutingNode, allocation: RoutingAllocation): Decision =
    refuseMove(shardRouting, allocation)

  override def canForceAllocateDuringReplace(shardRouting: ShardRouting, node: RoutingNode,
                                             allocation: RoutingAllocation): Decision =
    refuseMove(shardRouting, allocation)

  private def refuseMove(shardRouting: ShardRouting, allocation: RoutingAllocation): Decision =
    if shardRouting.primary && shardRouting.started && AspenMoveDecider.isAspen(shardRouting, allocation) then
      allocation.decision(Decision.NO, AspenMoveDecider.Name, AspenMoveDecider.Message)
    else
      allocation.decision(Decision.YES, AspenMoveDecider.Name, "the shard is not a started primary of an Aspen index")

object AspenMoveDecider:
  val Name = "aspen_move"

  val Message =
    "primaries of index.aspen.enabled indices cannot be moved until copy-free primary relocation (stage 3)"

  private def isAspen(shardRouting: ShardRouting, allocation: RoutingAllocation): Boolean =
    // findIndex: a shard of an index deleted meanwhile has no metadata, and is no Aspen shard to protect
    allocation.metadata().findIndex(shardRouting.index()).map(md => AspenStoreSettings.Enabled.get(md.getSettings))
      .orElse(false)
