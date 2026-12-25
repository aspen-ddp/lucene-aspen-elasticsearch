package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.cluster.routing.{ShardRouting, ShardRoutingRoleStrategy}

/** The cluster's shard roles (through the fork's per-index overloads): an `index.aspen.enabled` index's primary is a
  * `DEFAULT` copy, which indexes and searches, and each of its replicas a `SEARCH_ONLY` copy, which reads the
  * primary's Aspen index in place (`AspenSearchEngine`) and is recovered by an open
  * (`TransportAspenReplicaRecoveryAction`). A separated index's primary (`AspenStoreSettings.isSeparated`) is an
  * `INDEX_ONLY` copy instead, which no search reaches. Every other index's copies are `DEFAULT`, as without a plugin
  * strategy, and so are the answers of the overloads without the index's metadata, which Elasticsearch asks only where
  * it does not know the index
  */
object AspenRoleStrategy extends ShardRoutingRoleStrategy:
  override def newEmptyRole(copyIndex: Int): ShardRouting.Role = ShardRouting.Role.DEFAULT

  override def newReplicaRole(): ShardRouting.Role = ShardRouting.Role.DEFAULT

  override def newEmptyRole(copyIndex: Int, indexMetadata: IndexMetadata): ShardRouting.Role =
    if copyIndex > 0 then
      newReplicaRole(indexMetadata)
    else if AspenStoreSettings.isSeparated(indexMetadata.getSettings) then
      ShardRouting.Role.INDEX_ONLY
    else
      ShardRouting.Role.DEFAULT

  override def newReplicaRole(indexMetadata: IndexMetadata): ShardRouting.Role =
    if isAspen(indexMetadata) then ShardRouting.Role.SEARCH_ONLY else ShardRouting.Role.DEFAULT

  override def newRestoredRole(copyIndex: Int, indexMetadata: IndexMetadata): ShardRouting.Role =
    newEmptyRole(copyIndex, indexMetadata)

  private def isAspen(indexMetadata: IndexMetadata): Boolean =
    AspenStoreSettings.Enabled.get(indexMetadata.getSettings)
