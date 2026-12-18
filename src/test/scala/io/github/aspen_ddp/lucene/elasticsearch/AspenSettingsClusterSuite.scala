package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction
import org.elasticsearch.cluster.metadata.{ComposableIndexTemplate, Template}
import org.elasticsearch.common.settings.Settings

/** `index.aspen.enabled` on a running cluster: what is refused when an index is created, and that other indices are
  * untouched. What needs an Aspen index to exist (replica updates, resizes) is in `AspenClusterSuite`
  */
class AspenSettingsClusterSuite extends AspenElasticsearchSuite:
  private def aspen(extra: (String, Any)*): Settings =
    val b = Settings.builder().put("index.aspen.enabled", true).put("index.number_of_shards", 1)
    extra.foreach((k, v) => b.put(k, v.toString))
    b.build()

  private def replicasOf(cluster: TestCluster, name: String): String =
    cluster.client().admin().indices().prepareGetSettings(TestCluster.timeValue(TestCluster.Timeout), name).get()
      .getIndexToSettings.get(name).get("index.number_of_replicas")

  private def createRefused(cluster: TestCluster, name: String, settings: Settings): String =
    val e = intercept[IllegalArgumentException]:
      cluster.client().admin().indices().prepareCreate(name).setSettings(settings).get()
    e.getMessage

  atest("creating an Aspen index with auto-expanded replicas or another store type is refused; replicas are accepted"):
    withCluster(2): cluster =>
      createRefused(cluster, "a", aspen("index.auto_expand_replicas" -> "0-all")) should
        include("index.auto_expand_replicas")
      createRefused(cluster, "f", aspen("index.store.type" -> "fs")) should include("index.store.type")
      createRefused(cluster, "s", Settings.builder().put("index.store.type", "aspen").build()) should
        include("index.aspen.enabled")
      cluster.client().admin().indices().prepareGetIndex(TestCluster.timeValue(TestCluster.Timeout)).get()
        .indices() shouldBe empty
      // No Aspen client on these nodes: the index is created, its shards fail
      cluster.client().admin().indices().prepareCreate("r").setSettings(aspen("index.number_of_replicas" -> 1))
        .setWaitForActiveShards(0).get()
      replicasOf(cluster, "r") shouldBe "1"

  atest("Review Focus 1: a template's replica count beats the provider's 0"):
    withCluster(2): cluster =>
      val template = ComposableIndexTemplate.builder().indexPatterns(java.util.List.of("logs-*"))
        .template(Template.builder().settings(Settings.builder().put("index.number_of_replicas", 1))).build()
      cluster.client().execute(TransportPutComposableIndexTemplateAction.TYPE,
        TransportPutComposableIndexTemplateAction.Request("t").indexTemplate(template)).get()
      cluster.client().admin().indices().prepareCreate("logs-1").setSettings(aspen()).setWaitForActiveShards(0).get()
      replicasOf(cluster, "logs-1") shouldBe "1"

  atest("a plain index and a hidden dot index get none of the Aspen settings"):
    withCluster(2): cluster =>
      for name <- Seq("plain", ".hidden-plain") do
        cluster.client().admin().indices().prepareCreate(name)
          .setSettings(Settings.builder().put("index.hidden", true).put("index.number_of_replicas", 1)).get()
        val s = cluster.client().admin().indices()
          .prepareGetSettings(TestCluster.timeValue(TestCluster.Timeout), name).get().getIndexToSettings.get(name)
        s.get("index.store.type") shouldBe null
        s.get("index.allocation.existing_shards_allocator") shouldBe null
        s.get("index.number_of_replicas") shouldBe "1"
      succeed
