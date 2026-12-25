package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.admin.indices.template.put.{PutComponentTemplateAction,
  TransportPutComposableIndexTemplateAction}
import org.elasticsearch.cluster.metadata.{ComponentTemplate, ComposableIndexTemplate, Template}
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

  /** The messages of the `IllegalArgumentException` that setting `index`'s replica count to `replicas` fails with and
    * of its causes: Elasticsearch wraps an update validator's refusal in its own
    */
  private def updateRefused(cluster: TestCluster, index: String, replicas: Int): String =
    val e = intercept[IllegalArgumentException](updateReplicas(cluster, index, replicas))
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  private def updateReplicas(cluster: TestCluster, index: String, replicas: Int): Unit =
    cluster.client().admin().indices().prepareUpdateSettings(index)
      .setSettings(Settings.builder().put("index.number_of_replicas", replicas)).get()

  atest("Review Focus 2: a separated index refuses 0 replicas, at creation, open and closed"):
    withAspenCluster(2): cluster =>
      val message = AspenStoreSettings.SeparatedWithoutReplicasMessage
      val separated = "index.aspen.primary_searchable" -> false
      createRefused(cluster, "none", aspen(separated, "index.number_of_replicas" -> 0)) should include(message)
      AspenClusterOps.create(cluster, "s", aspen(separated))
      replicasOf(cluster, "s") shouldBe "1"
      updateRefused(cluster, "s", 0) should include(message)
      replicasOf(cluster, "s") shouldBe "1"
      updateReplicas(cluster, "s", 2)
      replicasOf(cluster, "s") shouldBe "2"
      updateReplicas(cluster, "s", 1)
      cluster.client().admin().indices().prepareClose("s").get().isAcknowledged shouldBe true
      updateRefused(cluster, "s", 0) should include(message)
      replicasOf(cluster, "s") shouldBe "1"

  atest("Review Focus 3: a template naming only the two Aspen settings makes separated indices"):
    withAspenCluster(2): cluster =>
      val template = ComposableIndexTemplate.builder().indexPatterns(java.util.List.of("sep-*"))
        .template(Template.builder().settings(Settings.builder().put("index.aspen.enabled", true)
          .put("index.aspen.primary_searchable", false))).build()
      cluster.client().execute(TransportPutComposableIndexTemplateAction.TYPE,
        TransportPutComposableIndexTemplateAction.Request("t").indexTemplate(template)).get()
        .isAcknowledged shouldBe true
      cluster.client().admin().indices().prepareCreate("sep-1").get()
      cluster.waitForGreen("sep-1")
      replicasOf(cluster, "sep-1") shouldBe "1"
      cluster.client().admin().indices().prepareGetSettings(TestCluster.timeValue(TestCluster.Timeout), "sep-1").get()
        .getSetting("sep-1", "index.write.wait_for_active_shards") shouldBe "0"

  atest("component templates and a legacy template naming only Aspen settings are accepted and separate their indices"):
    withAspenCluster(2): cluster =>
      val enabled = Settings.builder().put("index.aspen.enabled", true).build()
      val unsearchable = Settings.builder().put("index.aspen.primary_searchable", false).build()
      val both = Settings.builder().put(enabled).put(unsearchable).build()
      for (name, settings) <- Seq("both" -> both, "enabled" -> enabled, "unsearchable" -> unsearchable) do
        withClue(s"component $name: "):
          cluster.client().execute(PutComponentTemplateAction.INSTANCE, new PutComponentTemplateAction.Request(name)
            .componentTemplate(new ComponentTemplate(Template.builder().settings(settings).build(), null, null))).get()
            .isAcknowledged shouldBe true
      for (name, components) <- Seq("one" -> Seq("both"), "two" -> Seq("enabled", "unsearchable")) do
        val template = ComposableIndexTemplate.builder().indexPatterns(java.util.List.of(s"$name-*"))
          .componentTemplates(java.util.List.of(components*)).build()
        cluster.client().execute(TransportPutComposableIndexTemplateAction.TYPE,
          TransportPutComposableIndexTemplateAction.Request(name).indexTemplate(template)).get()
          .isAcknowledged shouldBe true
      cluster.client().admin().indices().preparePutTemplate("legacy")
        .setPatterns(java.util.List.of("legacy-*")).setSettings(both).get().isAcknowledged shouldBe true
      for name <- Seq("one-1", "two-1", "legacy-1") do
        withClue(s"$name: "):
          cluster.client().admin().indices().prepareCreate(name).get()
          cluster.waitForGreen(name)
          replicasOf(cluster, name) shouldBe "1"
      createRefused(cluster, "legacy-2", Settings.builder().put("index.number_of_replicas", 0).build()) should
        include(AspenStoreSettings.SeparatedWithoutReplicasMessage)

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
