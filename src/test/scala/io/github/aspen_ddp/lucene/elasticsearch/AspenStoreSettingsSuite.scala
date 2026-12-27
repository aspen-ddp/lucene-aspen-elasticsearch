package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.common.settings.{Setting, Settings}
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.{IndexModule, IndexVersion}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.jdk.CollectionConverters.*

class AspenStoreSettingsSuite extends AnyFunSuite with Matchers:
  EsLogging.ensure()

  private def settings(kv: (String, Any)*): Settings =
    val b = Settings.builder()
    kv.foreach((k, v) => b.put(k, v.toString))
    b.build()

  private val enabled = "index.aspen.enabled" -> true
  private val noReplicas = "index.number_of_replicas" -> 0
  private val separated = "index.aspen.primary_searchable" -> false
  private val store = "index.store.type"
  private val allocator = "index.allocation.existing_shards_allocator"

  /** What the provider adds for `input`, as a create request or template's settings */
  private def provided(input: Settings, indexName: String = "idx"): Settings =
    val b = Settings.builder()
    AspenStoreSettings.provider.provideAdditionalSettings(indexName, null, null, false, null, Instant.now(), input,
      java.util.List.of(), IndexVersion.current(), b)
    b.build()

  private def refused(s: Settings): String =
    intercept[IllegalArgumentException](AspenStoreSettings.check(s)).getMessage

  test("check refuses index.aspen.enabled with another store type, naming both settings"):
    val m = refused(settings(enabled, noReplicas, store -> "fs"))
    assert(m.contains("index.aspen.enabled") && m.contains("index.store.type") && m.contains("fs"))

  test("check refuses index.aspen.enabled with an explicitly empty store type"):
    assert(refused(settings(enabled, noReplicas, store -> "")).contains("index.store.type"))

  test("check refuses store type aspen without index.aspen.enabled"):
    assert(refused(settings(store -> "aspen")).contains("index.aspen.enabled"))

  test("check refuses index.aspen.enabled with an existing-shards allocator other than aspen"):
    val m = refused(settings(enabled, noReplicas, store -> "aspen", allocator -> "gateway_allocator"))
    assert(m.contains(allocator) && m.contains("gateway_allocator"))

  test("check accepts replicas and refuses auto-expanded replicas on an Aspen index"):
    AspenStoreSettings.check(settings(enabled, store -> "aspen", "index.number_of_replicas" -> 2))
    val auto = refused(settings(enabled, store -> "aspen", "index.number_of_replicas" -> 0,
      "index.auto_expand_replicas" -> "0-1"))
    assert(auto.contains("index.auto_expand_replicas") && auto.contains("0-1"))

  test("check accepts index.aspen.enabled with an unset store type and allocator (template validation)"):
    AspenStoreSettings.check(settings(enabled, "index.number_of_replicas" -> 0))

  test("check accepts a complete Aspen index and a plain index"):
    AspenStoreSettings.check(settings(enabled, store -> "aspen", allocator -> "aspen", "index.number_of_replicas" -> 0))
    AspenStoreSettings.check(settings("index.number_of_replicas" -> 2))

  test("index.aspen.enabled alone, with Elasticsearch's default of one replica, passes request validation"):
    assert(AspenStoreSettings.Enabled.get(settings(enabled)))

  test("the provider adds the store type, allocator, node-left delay and no replicas to an Aspen index"):
    val p = provided(settings(enabled))
    assert(p.get(store) == "aspen")
    assert(p.get(allocator) == "aspen")
    assert(p.get("index.unassigned.node_left.delayed_timeout") == "0")
    assert(p.get("index.number_of_replicas") == "0")

  test("the provider leaves explicit store type and replicas to the request, which check then judges"):
    val p = provided(settings(enabled, store -> "aspen", "index.number_of_replicas" -> 1))
    assert(p.get(store) == null)
    assert(p.get("index.number_of_replicas") == null)

  test("the provider adds nothing to a plain index"):
    assert(provided(settings("index.number_of_replicas" -> 1)).isEmpty)
    assert(provided(Settings.EMPTY).isEmpty)

  test("the provider declares every setting it adds"):
    val added = provided(settings(enabled)).keySet.asScala ++ provided(settings(enabled, separated)).keySet.asScala
    assert(added.subsetOf(AspenStoreSettings.provider.affectedSettings.asScala))

  test("index.aspen.primary_searchable defaults to true, is final, and a restore may change it"):
    val s = AspenStoreSettings.PrimarySearchable
    assert(s.getKey == "index.aspen.primary_searchable")
    assert(s.get(Settings.EMPTY) && s.hasIndexScope && s.isFinal)
    assert(!s.getProperties.contains(Setting.Property.UnmodifiableOnRestore))
    assert(AspenPlugin().getSettings.contains(s))

  test("the provider gives a separated index 1 replica and no wait for active shards"):
    val p = provided(settings(enabled, separated))
    assert(p.get("index.number_of_replicas") == "1")
    assert(p.get("index.write.wait_for_active_shards") == "0")

  test("the provider overrides neither default of a separated index"):
    val p = provided(settings(enabled, separated, "index.number_of_replicas" -> 2,
      "index.write.wait_for_active_shards" -> 1))
    assert(p.get("index.number_of_replicas") == null)
    assert(p.get("index.write.wait_for_active_shards") == null)

  test("the provider sets no wait_for_active_shards on an Aspen index that is not separated"):
    assert(provided(settings(enabled)).get("index.write.wait_for_active_shards") == null)

  test("the provider refuses a new separated index without Aspen or with 0 replicas"):
    def refusedNew(s: Settings) = intercept[IllegalArgumentException](provided(s)).getMessage
    assert(refusedNew(settings(separated)) == AspenStoreSettings.SeparatedWithoutAspenMessage)
    assert(refusedNew(settings(enabled, separated, noReplicas)) == AspenStoreSettings.SeparatedWithoutReplicasMessage)

  test("check accepts what template validation makes of a separated index's settings"):
    // A component or legacy template's temporary index: no provider values, and a replica count of 0 if it names none
    AspenStoreSettings.check(settings(enabled, separated, noReplicas))
    AspenStoreSettings.check(settings(separated, noReplicas))

  test("the plugin registers index.aspen.enabled and the provider"):
    val plugin = AspenPlugin()
    assert(plugin.getSettings.contains(AspenStoreSettings.Enabled))
    assert(AspenStoreSettings.Enabled.hasIndexScope && AspenStoreSettings.Enabled.isFinal)

  test("index.aspen.enabled is final, and a restore can neither change nor remove it"):
    val properties = AspenStoreSettings.Enabled.getProperties
    assert(properties.contains(Setting.Property.Final))
    assert(properties.contains(Setting.Property.UnmodifiableOnRestore))

  /** Index metadata of a one-shard index with `kv` among its settings */
  private def metadata(kv: (String, Any)*): IndexMetadata =
    IndexMetadata.builder("idx")
      .settings(settings((Seq[(String, Any)](
        IndexMetadata.SETTING_VERSION_CREATED -> IndexVersion.current(),
        IndexMetadata.SETTING_NUMBER_OF_SHARDS -> 1,
        IndexMetadata.SETTING_NUMBER_OF_REPLICAS -> 0) ++ kv)*))
      .build()

  private val aspenStore = store -> "aspen"
  private val aspenAllocator = allocator -> "aspen"
  private val whole = metadata(enabled, aspenStore, aspenAllocator)

  test("checkRestore accepts an Aspen index restored with its store type"):
    AspenStoreSettings.checkRestore(whole, whole)

  test("checkRestore refuses an Aspen index restored with another store type, naming it"):
    val e = intercept[IllegalArgumentException](
      AspenStoreSettings.checkRestore(whole, metadata(enabled, store -> "fs", aspenAllocator)))
    e.getMessage should (include("index.store.type") and include("[fs]") and include("aspen"))

  test("checkRestore refuses an Aspen index restored without its store type"):
    val e = intercept[IllegalArgumentException](
      AspenStoreSettings.checkRestore(whole, metadata(enabled, aspenAllocator)))
    e.getMessage should include("index.store.type")

  test("checkRestore refuses an Aspen index restored with another allocator or none, and accepts getting it back"):
    val other = metadata(enabled, aspenStore, allocator -> "gateway_allocator")
    for restored <- Seq(metadata(enabled, aspenStore), other) do
      val e = intercept[IllegalArgumentException](AspenStoreSettings.checkRestore(whole, restored))
      e.getMessage should include(allocator)
    AspenStoreSettings.checkRestore(metadata(enabled, aspenStore), whole)

  test("checkRestore accepts any store type change on a plain index but aspen"):
    AspenStoreSettings.checkRestore(metadata(store -> "fs"), metadata(store -> "niofs"))
    AspenStoreSettings.checkRestore(metadata(store -> "fs"), metadata())

  test("checkRestore refuses a plain index restored with store type aspen, naming index.aspen.enabled"):
    val e = intercept[IllegalArgumentException](AspenStoreSettings.checkRestore(metadata(), metadata(aspenStore)))
    e.getMessage should include("index.aspen.enabled")

  test("checkRestore accepts separating an index with a replica and joining it again, and refuses 0 replicas"):
    val one = "index.number_of_replicas" -> 1
    val apart = metadata(enabled, aspenStore, aspenAllocator, separated, one)
    AspenStoreSettings.checkRestore(whole, apart)
    AspenStoreSettings.checkRestore(apart, whole)
    val m = intercept[IllegalArgumentException](AspenStoreSettings.checkRestore(whole,
      metadata(enabled, aspenStore, aspenAllocator, separated))).getMessage
    assert(m == AspenStoreSettings.SeparatedWithoutReplicasMessage)

  test("checkRestore refuses separating a plain index"):
    val m = intercept[IllegalArgumentException](AspenStoreSettings.checkRestore(metadata(), metadata(separated)))
      .getMessage
    assert(m == AspenStoreSettings.SeparatedWithoutAspenMessage)

  test("the plugin registers a restore validator that runs checkRestore"):
    val validators = AspenPlugin().getRestoredIndexMetadataValidators.asScala.toSeq
    validators should have size 1
    intercept[IllegalArgumentException](validators.head.validate(null, whole,
      metadata(enabled, store -> "fs", aspenAllocator)))

  test("the replica fallback poll interval defaults to 30s and is a dynamic index setting"):
    val setting = AspenStoreSettings.ReplicaFallbackPollInterval
    assert(setting.getKey == "index.aspen.replica_fallback_poll_interval")
    assert(setting.get(Settings.EMPTY) == TimeValue.timeValueSeconds(30))
    assert(setting.isDynamic && setting.hasIndexScope)

  test("the replica fallback poll interval refuses less than 1s"):
    intercept[IllegalArgumentException]:
      AspenStoreSettings.ReplicaFallbackPollInterval.get(
        settings("index.aspen.replica_fallback_poll_interval" -> "500ms"))
