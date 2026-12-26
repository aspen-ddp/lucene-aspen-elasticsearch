package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.ClusterState
import org.elasticsearch.cluster.node.DiscoveryNode
import org.elasticsearch.index.shard.ShardId

/** Where a shard's primary is, for the search copies that need something of it (`TransportAspenFlushAction`,
  * `TransportAspenWakeAction`)
  */
object AspenPrimaries:
  /** The node of `shardId`'s active primary in `state`; `None` if the shard is missing from `state`, or its primary is
    * unassigned or initializing. A relocating primary's is its source, until the target has started
    */
  def activeNode(state: ClusterState, shardId: ShardId): Option[DiscoveryNode] =
    val routing = state.globalRoutingTable().indexRouting(state.metadata(), shardId.getIndex)
    for
      table <- if routing.isPresent then Some(routing.get) else None
      shard <- Option(table.shard(shardId.id))
      primary <- Option(shard.primaryShard) if primary.active
      node <- Option(state.nodes().get(primary.currentNodeId))
    yield node
