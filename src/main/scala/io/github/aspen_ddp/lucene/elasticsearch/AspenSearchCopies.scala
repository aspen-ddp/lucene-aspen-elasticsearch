package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.ClusterState
import org.elasticsearch.index.shard.ShardId

/** Whether a shard of an Aspen index has a search copy (an unpromotable, `SEARCH_ONLY` replica) that reads what its
  * primary publishes: `AspenPrimaryEngine` lets the primary go search-idle only without one
  */
object AspenSearchCopies:
  /** Whether `state`'s routing table holds an assigned search copy of `shardId`. Only assigned copies count: an
    * unassigned replica reads nothing. Initializing ones do, so a replica being recovered already makes the primary
    * refresh on schedule, publishing what it held back while idle. A shard missing from `state` (its index being
    * created or deleted, or a state not yet applied) counts as having one: the primary then refreshes as it always
    * did
    */
  def exist(state: ClusterState, shardId: ShardId): Boolean =
    val routing = state.globalRoutingTable().indexRouting(state.metadata(), shardId.getIndex)
    if routing.isEmpty || shardId.id >= routing.get.size then true
    else !routing.get.shard(shardId.id).assignedUnpromotableShards().isEmpty
