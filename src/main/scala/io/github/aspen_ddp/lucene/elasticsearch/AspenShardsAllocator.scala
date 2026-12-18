package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.routing.allocation.{AllocateUnassignedDecision, ExistingShardsAllocator, FailedShard,
  RoutingAllocation}
import org.elasticsearch.cluster.routing.ShardRouting

import java.util.function.Predicate

/** The `aspen` existing-shards allocator of Aspen indices (`index.allocation.existing_shards_allocator: aspen`). It
  * declines every shard, so Elasticsearch's balancer places it on any eligible node at once, under every decider, and
  * never fetches the nodes' shard listings: every copy of an Aspen shard opens the one Aspen index, wherever it is. A
  * restarted node's shard, and a lost node's primary, are therefore placed at once, at a raised primary term, which
  * takes `write.lock` from any earlier writer without waiting for its lease. See "Lost primaries and restarts" in
  * docs/superpowers/specs/2026-12-18-store-design.md
  */
final class AspenShardsAllocator extends ExistingShardsAllocator:
  override def beforeAllocation(allocation: RoutingAllocation): Unit = ()

  override def afterPrimariesBeforeReplicas(allocation: RoutingAllocation,
                                            isRelevantShardPredicate: Predicate[ShardRouting]): Unit = ()

  /** Declines: the balancer allocates the shard */
  override def allocateUnassigned(shardRouting: ShardRouting, allocation: RoutingAllocation,
                                  unassignedAllocationHandler: ExistingShardsAllocator.UnassignedAllocationHandler)
      : Unit = ()

  override def explainUnassignedShardAllocation(unassignedShard: ShardRouting, routingAllocation: RoutingAllocation)
      : AllocateUnassignedDecision = AllocateUnassignedDecision.NOT_TAKEN

  override def cleanCaches(): Unit = ()

  override def applyStartedShards(startedShards: java.util.List[ShardRouting], allocation: RoutingAllocation): Unit = ()

  override def applyFailedShards(failedShards: java.util.List[FailedShard], allocation: RoutingAllocation): Unit = ()

  override def getNumberOfInFlightFetches: Int = 0
