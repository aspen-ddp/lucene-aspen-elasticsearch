package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenIndex
import org.elasticsearch.action.admin.indices.shrink.{ResizeRequest, ResizeType, TransportResizeAction}
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction
import org.elasticsearch.cluster.metadata.{ComposableIndexTemplate, ProjectId, Template}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.query.QueryBuilders

import java.nio.file.{Files, Path}
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Aspen indices in a cluster of in-process nodes over an in-memory Aspen system: creation, indexing and search end to
  * end, replica updates (auto-expanded replicas refused), resizes refused, and a node without an Aspen client
  */
class AspenClusterSuite extends AspenElasticsearchSuite:
  private def aspenIndex(shards: Int = 3): Settings = Settings.builder()
    .put("index.number_of_shards", shards)
    .put(AspenStoreSettings.Enabled.getKey, true)
    .build()

  private def create(cluster: TestCluster, index: String, settings: Settings): Unit =
    cluster.client().admin().indices().prepareCreate(index).setSettings(settings).get()
    cluster.waitForGreen(index)

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private def settingsOf(cluster: TestCluster, index: String): Settings =
    cluster.client().admin().indices().prepareGetSettings(timeout, index).get().getIndexToSettings.get(index)

  /** Opens the Aspen index `name`, from a test thread (blocks on the in-memory system) */
  private def openAspenIndex(name: String): Try[AspenIndex] =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds))

  /** The entries under `dir`, recursively, `dir` excluded; none if it does not exist */
  private def under(dir: Path): Seq[Path] =
    if Files.exists(dir) then
      val s = Files.walk(dir)
      try s.iterator.asScala.filter(_ != dir).toSeq
      finally s.close()
    else
      Seq.empty

  private def index(cluster: TestCluster, name: String, docs: Range): Unit =
    for i <- docs do
      cluster.client().prepareIndex(name).setId(i.toString).setSource("n", i).get()

  private def count(cluster: TestCluster, name: String): Long =
    cluster.client().prepareSearch(name).setSize(0).setTrackTotalHits(true).get().getHits.getTotalHits.value()

  /** The message of the `IllegalArgumentException` `request` fails with, under any wrapping */
  private def refusal(request: => Any): String =
    val e = intercept[Exception](request)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
      .collectFirst { case iae: IllegalArgumentException => iae.getMessage }
      .getOrElse(throw e)

  atest("an Aspen index gets the store type, allocator, node-left delay and no replicas, and an Aspen index per shard"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", aspenIndex())
      val s = settingsOf(cluster, "aspen")
      s.get("index.store.type") shouldBe "aspen"
      s.get("index.allocation.existing_shards_allocator") shouldBe "aspen"
      s.get("index.unassigned.node_left.delayed_timeout") shouldBe "0"
      s.get("index.number_of_replicas") shouldBe "0"
      val uuid = cluster.indexUUID("aspen")
      for shard <- 0 until 3 do
        val name = AspenDirectoryFactory.indexName(uuid, shard)
        openAspenIndex(name).get.name shouldBe name
      succeed

  atest("a template enabling Aspen alone makes a matching index an Aspen index, with every Aspen setting"):
    withAspenCluster(2): cluster =>
      val template = ComposableIndexTemplate.builder().indexPatterns(java.util.List.of("aspen-logs-*"))
        .template(Template.builder().settings(Settings.builder().put(AspenStoreSettings.Enabled.getKey, true))).build()
      cluster.client().execute(TransportPutComposableIndexTemplateAction.TYPE,
        TransportPutComposableIndexTemplateAction.Request("aspen-logs").indexTemplate(template)).get()
      create(cluster, "aspen-logs-1", Settings.builder().put("index.number_of_shards", 2).build())
      val s = settingsOf(cluster, "aspen-logs-1")
      s.get(AspenStoreSettings.Enabled.getKey) shouldBe "true"
      s.get("index.store.type") shouldBe "aspen"
      s.get("index.allocation.existing_shards_allocator") shouldBe "aspen"
      s.get("index.number_of_replicas") shouldBe "0"
      index(cluster, "aspen-logs-1", 0 until 10)
      cluster.client().admin().indices().prepareRefresh("aspen-logs-1").get()
      count(cluster, "aspen-logs-1") shouldBe 10
      val uuid = cluster.indexUUID("aspen-logs-1")
      openAspenIndex(AspenDirectoryFactory.indexName(uuid, 1)).isSuccess shouldBe true

  atest("documents are found by search and get; the shards keep no local index or translog folder"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", aspenIndex())
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 1)
        .build())
      index(cluster, "aspen", 0 until 50)
      index(cluster, "plain", 0 until 5)
      cluster.client().admin().indices().prepareRefresh("aspen", "plain").get()
      count(cluster, "aspen") shouldBe 50
      count(cluster, "plain") shouldBe 5
      cluster.client().prepareSearch("aspen").setQuery(QueryBuilders.termQuery("n", 7)).get().getHits.getTotalHits
        .value() shouldBe 1
      cluster.client().prepareGet("aspen", "42").get().isExists shouldBe true
      cluster.client().admin().indices().prepareFlush("aspen").get()
      for shard <- 0 until 3 do
        val owner = cluster.nodeOf("aspen", shard)
        val paths = cluster.shardPaths(owner, "aspen", shard)
        paths should not be empty
        for path <- paths; folder <- Seq("index", "translog") do
          withClue(s"shard $shard's local $folder folder on ${cluster.nodeName(owner)}: "):
            Files.exists(path.resolve(folder)) shouldBe false
      val store = cluster.client().admin().indices().prepareStats("aspen").setStore(true).get().getTotal.getStore
      store.sizeInBytes shouldBe 0
      store.totalDataSetSizeInBytes should be > 0L

  atest("Review Focus 2: replicas of an Aspen index can be changed, including a reset to the default, " +
    "auto-expanded replicas refused"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", aspenIndex(1))
      def update(s: Settings.Builder): Unit =
        cluster.client().admin().indices().prepareUpdateSettings("aspen").setSettings(s).get()
      update(Settings.builder().put("index.number_of_replicas", 1))
      cluster.waitForGreen("aspen")
      update(Settings.builder().put("index.number_of_replicas", 0))
      update(Settings.builder().putNull("index.number_of_replicas"))
      cluster.waitForGreen("aspen")
      settingsOf(cluster, "aspen").get("index.number_of_replicas") shouldBe "1"
      refusal(update(Settings.builder().put("index.auto_expand_replicas", "0-1"))) should
        include("index.auto_expand_replicas")
      cluster.client().admin().indices().prepareClose("aspen").get()
      refusal(update(Settings.builder().put("index.auto_expand_replicas", "0-1"))) should
        include("index.auto_expand_replicas")
      settingsOf(cluster, "aspen").get("index.auto_expand_replicas") shouldBe null

  atest("shrink, split and clone involving an Aspen index are refused"):
    // One node: a shrink's source must have all its shards on one node, which Elasticsearch checks first
    withAspenCluster(1): cluster =>
      create(cluster, "aspen", aspenIndex(2))
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 2).put("index.number_of_replicas", 0)
        .build())
      for name <- Seq("aspen", "plain") do
        cluster.client().admin().indices().prepareUpdateSettings(name)
          .setSettings(Settings.builder().put("index.blocks.write", true)).get()
      def resize(t: ResizeType, source: String, target: String, settings: Settings.Builder = Settings.builder()) =
        val r = new ResizeRequest(timeout, timeout, t, source, target)
        r.setTargetIndexSettings(settings)
        refusal(cluster.client().execute(TransportResizeAction.TYPE, r).get())
      val shards = Settings.builder().put("index.number_of_shards", 1)
      resize(ResizeType.SHRINK, "aspen", "a1", shards) should include("shrunk, split or cloned")
      resize(ResizeType.SPLIT, "aspen", "a2", Settings.builder().put("index.number_of_shards", 4)) should
        include("shrunk, split or cloned")
      resize(ResizeType.CLONE, "aspen", "a3") should include("shrunk, split or cloned")
      resize(ResizeType.CLONE, "aspen", "a4", Settings.builder().put("index.aspen.enabled", false)) should
        include("index.aspen.enabled")
      resize(ResizeType.CLONE, "plain", "p1", Settings.builder().put("index.aspen.enabled", true)) should
        (include("shrunk, split or cloned") or include("index.aspen.enabled"))
      val indices = cluster.state().metadata.getProject(ProjectId.DEFAULT).indices.keySet.asScala
      indices shouldBe Set("aspen", "plain")

  atest("Review Focus 3: a node without aspen.client.config fails its Aspen shards, naming the setting"):
    val noClient = Settings.builder().put(AspenNodeSettings.ClientConfig.getKey, "").build()
    withAspenCluster(3, nodeSettings = i => if i == 2 then noClient else Settings.EMPTY): cluster =>
      val pinned = Settings.builder().put("index.routing.allocation.require._name", cluster.nodeName(2))
      cluster.client().admin().indices().prepareCreate("aspen")
        .setSettings(Settings.builder().put(aspenIndex(1)).put(pinned.build())).setWaitForActiveShards(0).get()
      cluster.client().admin().indices().prepareCreate("plain")
        .setSettings(Settings.builder().put("index.number_of_replicas", 0).put(pinned.build())).get()
      cluster.waitForGreen("plain")
      val deadline = System.nanoTime() + 30.seconds.toNanos
      def failure: Option[String] =
        val info = cluster.state().routingTable(ProjectId.DEFAULT).index("aspen").shard(0).primaryShard.unassignedInfo
        Option(info).filter(_.failedAllocations > 0).map(_.details)
      while failure.isEmpty && System.nanoTime() < deadline do
        Thread.sleep(100)
      failure.getOrElse(fail("the shard never failed")) should include("aspen.client.config")
