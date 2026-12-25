package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.cluster.routing.ShardRouting.Role
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.IndexVersion
import org.scalatest.funsuite.AnyFunSuite

/** The role each kind of index gives each of its copies */
class AspenRoleStrategySuite extends AnyFunSuite:
  EsLogging.ensure()

  private def metadata(extra: (String, Any)*): IndexMetadata =
    val b = Settings.builder()
      .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
      .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
      .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
    extra.foreach((k, v) => b.put(k, v.toString))
    IndexMetadata.builder("i").settings(b).build()

  private def check(md: IndexMetadata, primary: Role, replica: Role): Unit =
    assert(AspenRoleStrategy.newEmptyRole(0, md) == primary)
    assert(AspenRoleStrategy.newRestoredRole(0, md) == primary)
    assert(AspenRoleStrategy.newEmptyRole(1, md) == replica)
    assert(AspenRoleStrategy.newRestoredRole(1, md) == replica)
    assert(AspenRoleStrategy.newReplicaRole(md) == replica)

  test("a separated index has an INDEX_ONLY primary and SEARCH_ONLY replicas"):
    check(metadata("index.aspen.enabled" -> true, "index.aspen.primary_searchable" -> false), Role.INDEX_ONLY,
      Role.SEARCH_ONLY)

  test("an Aspen index that is not separated has a DEFAULT primary and SEARCH_ONLY replicas"):
    check(metadata("index.aspen.enabled" -> true), Role.DEFAULT, Role.SEARCH_ONLY)

  test("a plain index has DEFAULT copies"):
    check(metadata(), Role.DEFAULT, Role.DEFAULT)
