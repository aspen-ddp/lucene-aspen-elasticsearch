package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.ClusterState
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.index.shard.ShardId

import scala.jdk.CollectionConverters.*

/** The search copies (unpromotable, `SEARCH_ONLY` replicas) of a shard of an Aspen index, which read what its primary
  * publishes: `AspenPrimaryEngine` lets the primary go search-idle only once each has consented to being held back
  */
object AspenSearchCopies:
  /** The assigned search copies of `shardId` in `state`'s routing table; `None` if the shard is missing from `state`
    * (its index being created or deleted, or a state not yet applied). A relocating copy is there twice, as its source
    * and as its target, each with its own allocation id: both read what the primary publishes. An initializing copy is
    * there too, so a replica being recovered already makes the primary refresh on schedule, publishing what it held
    * back while idle; an unassigned one, which reads nothing, is not
    */
  def assigned(state: ClusterState, shardId: ShardId): Option[Seq[ShardRouting]] =
    val routing = state.globalRoutingTable().indexRouting(state.metadata(), shardId.getIndex)
    if routing.isEmpty || shardId.id >= routing.get.size then None
    else Some(routing.get.shard(shardId.id).assignedUnpromotableShards().asScala.toSeq)
