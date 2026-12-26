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
  * may not remain, it then moves, copy-free, to a node taking primaries. The master decides, so it reads each node's value from the attribute the node
  * publishes (`AspenNodeSettings.copiesAttribute`)
  */
final class AspenCopiesDecider extends AllocationDecider:
  override def canAllocate(shard: ShardRouting, node: RoutingNode, allocation: RoutingAllocation): Decision =
    if AspenCopiesDecider.startsFromLocalShards(shard) then
      Decision.ALWAYS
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
