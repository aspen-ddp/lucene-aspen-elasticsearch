package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenIndex
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import org.apache.logging.log4j.{Level, LogManager}
import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.admin.indices.alias.Alias
import org.elasticsearch.action.admin.indices.dangling.import_index.{ImportDanglingIndexRequest,
  TransportImportDanglingIndexAction}
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest
import org.elasticsearch.action.admin.indices.shrink.{ResizeRequest, ResizeType, TransportResizeAction}
import org.elasticsearch.action.admin.indices.template.put.{PutComponentTemplateAction,
  TransportPutComposableIndexTemplateAction}
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.cluster.block.{ClusterBlockLevel, ClusterBlocks}
import org.elasticsearch.cluster.metadata.{ComponentTemplate, ComposableIndexTemplate, DataStream,
  DataStreamFailureStore, DataStreamOptions, IndexMetadata, MetadataIndexTemplateService, ProjectId, ProjectMetadata,
  Template}
import org.elasticsearch.cluster.routing.RoutingTable
import org.elasticsearch.cluster.routing.allocation.AllocationService
import org.elasticsearch.cluster.{ClusterState, ClusterStateUpdateTask}
import org.elasticsearch.common.UUIDs
import org.elasticsearch.common.compress.CompressedXContent
import org.elasticsearch.common.logging.Loggers
import org.elasticsearch.common.settings.{IndexScopedSettings, Settings}
import org.elasticsearch.features.{FeatureSpecification, NodeFeature}
import org.elasticsearch.index.mapper.{Mapper, TextFieldMapper}
import org.elasticsearch.index.{CompositeIndexEventListener, IndexSettingProvider, IndexVersion}
import org.elasticsearch.indices.{ExecutorNames, SystemDataStreamDescriptor, SystemIndexDescriptor,
  SystemIndexSettingsUpdateService}
import org.elasticsearch.plugins.{MapperPlugin, Plugin, SystemIndexPlugin}
import org.elasticsearch.snapshots.RestoreService
import org.elasticsearch.xcontent.XContentType
import org.scalatest.Assertion

import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.CompletableFuture
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** With `aspen.cluster_state.enabled`, every index is an Aspen index, however it comes into the cluster, or is refused
  * with a message that names the mode
  */
class AspenEveryIndexSuite extends AspenElasticsearchSuite:
  import AspenEveryIndexSuite.*

  // Each warns of what these tests bring about
  List(classOf[CompositeIndexEventListener], classOf[AspenPlainIndexWarning], classOf[RestoreService],
    classOf[IndexScopedSettings], classOf[SystemIndexSettingsUpdateService]).foreach: c =>
    Loggers.setLevel(LogManager.getLogger(c), Level.OFF)

  private val Mode = "aspen.cluster_state.enabled"
  private val Expand = "index.auto_expand_replicas"
  private val Replicas = "index.number_of_replicas"

  private def settings(kv: (String, Any)*): Settings =
    val b = Settings.builder()
    kv.foreach((k, v) => if v == null then b.putNull(k) else b.put(k, v.toString))
    b.build()

  private val inMode = settings(Mode -> true, "aspen.cluster_state.heartbeat_frequency" -> "3s")

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  /** The messages of the exception `request` fails with and its causes, one per line */
  private def refusal(request: => Any): String =
    val e = intercept[Exception](request)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  private def project(cluster: TestCluster): ProjectMetadata = cluster.state().metadata.getProject(ProjectId.DEFAULT)

  private def indexNames(cluster: TestCluster): Set[String] = project(cluster).indices.keySet.asScala.toSet

  private def admin(cluster: TestCluster) = cluster.client().admin().indices()

  /** `index` has the settings of an Aspen index with `replicas` replicas that never expand, its data is in Aspen, and
    * none of it is on a node's disk
    */
  private def assertInAspen(cluster: TestCluster, index: String, replicas: Int = 0): Assertion =
    withClue(s"$index: "):
      val s = project(cluster).index(index).getSettings
      s.get("index.aspen.enabled") shouldBe "true"
      s.get("index.store.type") shouldBe "aspen"
      s.get("index.allocation.existing_shards_allocator") shouldBe "aspen"
      s.get(Expand) shouldBe "false"
      s.get(Replicas) shouldBe replicas.toString
      // Not by the health: it is yellow already while a new index's primary is yet to start, and make the Aspen index
      eventually(30.seconds)(shardsOf(cluster, index).filter(_.primary).forall(_.active)) shouldBe true
      val name = AspenDirectoryFactory.indexName(cluster.indexUUID(index), 0)
      Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds).name shouldBe name
      for
        node <- cluster.running
        path <- cluster.shardPaths(node, index, 0)
        folder <- Seq("index", "translog")
      do
        Files.exists(path.resolve(folder)) shouldBe false
      succeed

  private def index(cluster: TestCluster, target: String, source: String) =
    cluster.client().index(new IndexRequest(target).create(true).source(source, XContentType.JSON)
      .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)).actionGet(timeout)

  private def putTemplate(cluster: TestCluster, name: String, s: Settings, dataStream: Boolean = false,
                          mapping: Option[String] = None): Unit =
    val template = Template.builder().settings(s)
    mapping.foreach(m => template.mappings(new CompressedXContent(m)))
    val b = ComposableIndexTemplate.builder().indexPatterns(java.util.List.of(s"$name-*")).priority(1000L)
    if dataStream then
      template.dataStreamOptions(new DataStreamOptions.Template(new DataStreamFailureStore.Template(true, null)))
      b.dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
    cluster.client().execute(TransportPutComposableIndexTemplateAction.TYPE,
      new TransportPutComposableIndexTemplateAction.Request(name).indexTemplate(b.template(template).build()))
      .actionGet(timeout).isAcknowledged shouldBe true

  // ---- The indices that Elasticsearch creates ----

  atest("created, auto-created and rolled over indices are in Aspen, with the replicas a request or template sets"):
    withAspenCluster(1, settings = inMode): cluster =>
      admin(cluster).prepareCreate("plain").get()
      assertInAspen(cluster, "plain")
      admin(cluster).prepareCreate("counted").setSettings(settings(Replicas -> 2, Expand -> "0-all"))
        .setWaitForActiveShards(1).get()
      assertInAspen(cluster, "counted", replicas = 2)
      index(cluster, "auto", """{"a": 1}""")
      assertInAspen(cluster, "auto")
      count(cluster, "auto") shouldBe 1
      admin(cluster).prepareCreate("roll-000001").addAlias(new Alias("roll").writeIndex(true)).get()
      admin(cluster).rolloverIndex(new RolloverRequest("roll", null)).actionGet(timeout).isRolledOver shouldBe true
      assertInAspen(cluster, "roll-000002")
      // As a request that copies an Aspen index's settings has them
      admin(cluster).prepareCreate("copied").setSettings(settings("index.aspen.enabled" -> true,
        "index.store.type" -> "aspen")).get()
      assertInAspen(cluster, "copied")
      // An explicit null is no choice
      admin(cluster).prepareCreate("null").setSettings(settings("index.aspen.enabled" -> null)).get()
      assertInAspen(cluster, "null")
      admin(cluster).prepareCreate("separated").setSettings(settings("index.aspen.primary_searchable" -> false))
        .setWaitForActiveShards(0).get()
      assertInAspen(cluster, "separated", replicas = 1)

  atest("templates that expand replicas are accepted, and their indices do not"):
    withAspenCluster(1, settings = inMode): cluster =>
      putTemplate(cluster, "composable", settings(Expand -> "0-1"))
      putTemplate(cluster, "counted", settings(Expand -> "0-1", Replicas -> 1))
      putTemplate(cluster, "separated", settings("index.aspen.primary_searchable" -> false))
      admin(cluster).preparePutTemplate("legacy").setPatterns(java.util.List.of("legacy-*"))
        .setSettings(settings(Expand -> "0-1")).get().isAcknowledged shouldBe true
      for name <- Seq("composable-1", "legacy-1", "counted-1", "separated-1") do
        admin(cluster).prepareCreate(name).setWaitForActiveShards(0).get()
      assertInAspen(cluster, "composable-1")
      assertInAspen(cluster, "legacy-1")
      assertInAspen(cluster, "counted-1", replicas = 1)
      assertInAspen(cluster, "separated-1", replicas = 1)

  atest("a data stream's backing and failure indices are in Aspen, and the failure store holds a failed document"):
    withAspenCluster(1, settings = inMode, plugins = Seq(classOf[FailureStorePlugin])): cluster =>
      putTemplate(cluster, "stream", settings(Expand -> "0-1"), dataStream = true,
        mapping = Some("""{"properties": {"n": {"type": "long"}}}"""))
      index(cluster, "stream-a", """{"@timestamp": "2026-01-01T00:00:00Z", "n": 1}""")
      index(cluster, "stream-a", """{"@timestamp": "2026-01-01T00:00:00Z", "n": "not a number"}""")
      def stream = project(cluster).dataStreams.get("stream-a")
      val Seq(backing) = stream.getIndices.asScala.toSeq.map(_.getName): @unchecked
      val Seq(failure) = stream.getFailureIndices.asScala.toSeq.map(_.getName): @unchecked
      assertInAspen(cluster, backing)
      assertInAspen(cluster, failure)
      count(cluster, backing) shouldBe 1
      count(cluster, failure) shouldBe 1
      for target <- Seq("stream-a", "stream-a::failures") do
        val created = admin(cluster).rolloverIndex(new RolloverRequest(target, null)).actionGet(timeout).getNewIndex
        assertInAspen(cluster, created)
      succeed

  atest("system indices and system data streams are in Aspen, whatever their descriptors ask for"):
    withAspenCluster(1, settings = inMode, plugins = Seq(classOf[SystemPlugin])): cluster =>
      index(cluster, ManagedIndex, """{"a": 1}""")
      assertInAspen(cluster, ManagedIndex)
      index(cluster, ".aspen-unmanaged-1", """{"a": 1}""")
      assertInAspen(cluster, ".aspen-unmanaged-1")
      index(cluster, SystemStream, """{"@timestamp": "2026-01-01T00:00:00Z"}""")
      val Seq(backing) = project(cluster).dataStreams.get(SystemStream).getIndices.asScala.toSeq: @unchecked
      assertInAspen(cluster, backing.getName)
      indexNames(cluster).filterNot(n => project(cluster).index(n).isSystem) shouldBe empty
      // Elasticsearch puts this over every provider. A node with it does not start, but a running cluster can get it
      cluster.client().admin().cluster().prepareUpdateSettings(timeout, timeout)
        .setPersistentSettings(settings("cluster.system_indices.auto_expand_replicas" -> "0-1")).get()
      refusal(index(cluster, ".aspen-unmanaged-2", "{}")) should
        include(AspenStoreSettings.AutoExpandMessage.format("0-1"))
      assertInAspen(cluster, ManagedIndex)

  // ---- Refusals ----

  atest("an index, or a composable template, that asks for another store is refused, naming the mode"):
    withAspenCluster(1, settings = inMode): cluster =>
      val others = Seq[(String, Any)]("index.aspen.enabled" -> false, "index.store.type" -> "fs",
        "index.store.type" -> "", "index.store.type" -> null)
      for (key, value) <- others do
        withClue(s"$key: $value: "):
          val create = refusal(admin(cluster).prepareCreate("other").setSettings(settings(key -> value)).get())
          create should (include(Mode) and include(key))
          if value != null then
            refusal(putTemplate(cluster, "other", settings(key -> value))) should (include(Mode) and include(key))
      // No provider sees a legacy template before an index is made from it
      admin(cluster).preparePutTemplate("legacy").setPatterns(java.util.List.of("legacy-*"))
        .setSettings(settings("index.aspen.enabled" -> false)).get()
      refusal(admin(cluster).prepareCreate("legacy-1").get()) should (include(Mode) and include("index.aspen.enabled"))
      refusal(index(cluster, "legacy-2", "{}")) should include(Mode)
      indexNames(cluster) shouldBe empty

  atest("a component template that asks for another store is refused through the composable templates that use it"):
    withAspenCluster(1, settings = inMode): cluster =>
      def putComponent(name: String, s: Settings): Unit =
        val request = PutComponentTemplateAction.Request(name)
        request.componentTemplate(new ComponentTemplate(Template.builder().settings(s).build(), null, null))
        cluster.client().execute(PutComponentTemplateAction.INSTANCE, request).actionGet(timeout)
          .isAcknowledged shouldBe true: Unit
      def putUsing(name: String, component: String): Unit =
        val template = ComposableIndexTemplate.builder().indexPatterns(java.util.List.of(s"$name-*")).priority(1000L)
          .componentTemplates(java.util.List.of(component)).build()
        cluster.client().execute(TransportPutComposableIndexTemplateAction.TYPE,
          new TransportPutComposableIndexTemplateAction.Request(name).indexTemplate(template)).actionGet(timeout)
          .isAcknowledged shouldBe true: Unit
      val elsewhere = settings("index.aspen.enabled" -> false)
      // By itself Elasticsearch asks no provider about it
      putComponent("elsewhere", elsewhere)
      refusal(putUsing("first", "elsewhere")) should (include(Mode) and include("index.aspen.enabled"))
      project(cluster).templatesV2.containsKey("first") shouldBe false

      putComponent("fine", settings("index.refresh_interval" -> "7s"))
      putUsing("second", "fine")
      refusal(putComponent("fine", elsewhere)) should (include(Mode) and include("index.aspen.enabled"))
      project(cluster).componentTemplates.get("fine").template.settings.keySet.asScala shouldBe
        Set("index.refresh_interval")
      admin(cluster).prepareCreate("second-1").get()
      assertInAspen(cluster, "second-1")

  atest("a dangling index is not imported"):
    withAspenCluster(1, settings = inMode): cluster =>
      refusal(cluster.client().execute(TransportImportDanglingIndexAction.TYPE,
        new ImportDanglingIndexRequest("some-uuid", true)).actionGet(timeout)) should
        (include(Mode) and include("some-uuid"))

  private def resize(cluster: TestCluster, kind: ResizeType, source: String, target: String, shards: Int): Unit =
    val request = new ResizeRequest(timeout, timeout, kind, source, target)
    request.setTargetIndexSettings(Settings.builder().put("index.number_of_shards", shards))
    cluster.client().execute(TransportResizeAction.TYPE, request).actionGet(timeout): Unit

  atest("split and clone are refused, and a shrink gives an Aspen index"):
    withAspenCluster(1, settings = inMode): cluster =>
      admin(cluster).prepareCreate("source").setSettings(settings("index.number_of_shards" -> 2)).get()
      admin(cluster).prepareUpdateSettings("source").setSettings(settings("index.blocks.write" -> true)).get()
      refusal(resize(cluster, ResizeType.SPLIT, "source", "split", 4)) should include("cannot be split or cloned")
      refusal(resize(cluster, ResizeType.CLONE, "source", "clone", 2)) should include("cannot be split or cloned")
      resize(cluster, ResizeType.SHRINK, "source", "shrunk", 1)
      project(cluster).index("shrunk").getNumberOfReplicas shouldBe 1
      assertInAspen(cluster, "shrunk", replicas = 1)

  atest("auto-expanded replicas cannot be turned on later, but an update that preserves existing values passes"):
    withAspenCluster(2, settings = inMode): cluster =>
      // As an enrich policy's run does with its index
      admin(cluster).prepareCreate("enrich").setSettings(settings(Expand -> "0-all")).get()
      admin(cluster).prepareUpdateSettings("enrich").setPreserveExisting(true)
        .setSettings(settings(Expand -> "0-all", "index.blocks.write" -> true)).get().isAcknowledged shouldBe true
      cluster.state().blocks.indexBlocked(ProjectId.DEFAULT, ClusterBlockLevel.WRITE, "enrich") shouldBe true
      assertInAspen(cluster, "enrich")

      admin(cluster).prepareCreate("docs").get()
      def update(value: String) =
        admin(cluster).prepareUpdateSettings("docs").setSettings(settings(Expand -> value)).get()
      refusal(update("0-1")) should include(AspenStoreSettings.AutoExpandMessage.format("0-1"))
      admin(cluster).prepareClose("docs").get()
      refusal(update("0-1")) should include(AspenStoreSettings.AutoExpandMessage.format("0-1"))
      admin(cluster).prepareOpen("docs").get()
      assertInAspen(cluster, "docs")
      // Back to Elasticsearch's default, which is false too
      update(null).isAcknowledged shouldBe true
      cluster.waitForGreen("docs")
      project(cluster).index("docs").getNumberOfReplicas shouldBe 0
      refusal(update("0-1")) should include(AspenStoreSettings.AutoExpandMessage.format("0-1"))

  // ---- A plain index in the mode, as no request can make one ----

  /** Puts an index of `shards` shards on local disks into the cluster state, past every check, blocked for writes */
  private def putPlain(cluster: TestCluster, name: String, shards: Int): Unit =
    val done = CompletableFuture[Unit]()
    val node = cluster.node(cluster.master).injector()
    val metadata = IndexMetadata.builder(name).settings(settings(
      IndexMetadata.SETTING_VERSION_CREATED -> IndexVersion.current(), IndexMetadata.SETTING_INDEX_UUID ->
        UUIDs.randomBase64UUID(), IndexMetadata.SETTING_NUMBER_OF_SHARDS -> shards, Replicas -> 0,
      "index.blocks.write" -> true)).setRoutingNumShards(shards * 2).build()
    cluster.clusterService(cluster.master).submitUnbatchedStateUpdateTask("a plain index", new ClusterStateUpdateTask:
      override def execute(state: ClusterState): ClusterState =
        val table = RoutingTable.builder(AspenRoleStrategy, state.routingTable(ProjectId.DEFAULT)).addAsNew(metadata)
        node.getInstance(classOf[AllocationService]).reroute(ClusterState.builder(state)
          .putProjectMetadata(ProjectMetadata.builder(state.metadata.getProject(ProjectId.DEFAULT))
            .put(metadata, false))
          .putRoutingTable(ProjectId.DEFAULT, table.build())
          .blocks(ClusterBlocks.builder().blocks(state.blocks).addBlocks(ProjectId.DEFAULT, metadata)).build(),
          "a plain index", ActionListener.noop())
      override def onFailure(e: Exception): Unit = done.completeExceptionally(e): Unit
      override def clusterStateProcessed(before: ClusterState, after: ClusterState): Unit = done.complete(()): Unit)
    done.get(30, java.util.concurrent.TimeUnit.SECONDS)
    cluster.waitForGreen(name)

  atest("a plain index is never copied, by a resize or a restore, and an Aspen index's snapshot restores"):
    withAspenCluster(1, settings = inMode): cluster =>
      putPlain(cluster, "local", 2)
      for (kind, shards) <- Seq(ResizeType.CLONE -> 2, ResizeType.SPLIT -> 4, ResizeType.SHRINK -> 1) do
        withClue(s"$kind: "):
          refusal(resize(cluster, kind, "local", "copy", shards)) should (include(Mode) and include("[copy]"))
      index(cluster, "docs", """{"a": 1}""")

      val snapshots = cluster.client().admin().cluster()
      snapshots.preparePutRepository(timeout, timeout, "repo").setType("fs")
        .setSettings(settings("location" -> cluster.repoPath.resolve("aspen"))).get()
      snapshots.prepareCreateSnapshot(timeout, "repo", "snap").setIndices("local", "docs").setWaitForCompletion(true)
        .get().getSnapshotInfo.failedShards shouldBe 0
      def restore(name: String, s: Settings = Settings.EMPTY, ignored: Seq[String] = Seq.empty) =
        snapshots.prepareRestoreSnapshot(timeout, "repo", "snap").setIndices(name).setRenamePattern("(.+)")
          .setRenameReplacement("restored-$1").setIndexSettings(s).setIgnoreIndexSettings(ignored*)
          .setWaitForCompletion(true).get().getRestoreInfo
      refusal(restore("local")) should (include(Mode) and include("cannot restore index [local]"))
      refusal(restore("local", settings("index.store.type" -> "aspen"))) should include(Mode)
      // As mounting it as a searchable snapshot does
      refusal(restore("docs", settings("index.store.type" -> "snapshot"))) should include("index.store.type")
      refusal(restore("docs", settings("index.allocation.existing_shards_allocator" -> "gateway_allocator"))) should
        include(Mode)
      refusal(restore("docs", ignored = Seq("index.allocation.*"))) should include(Mode)
      refusal(restore("docs", settings(Expand -> "0-1"))) should include(Expand)
      indexNames(cluster) shouldBe Set("local", "docs")
      restore("docs").failedShards shouldBe 0
      assertInAspen(cluster, "restored-docs")
      count(cluster, "restored-docs") shouldBe 1

  atest("the master warns once of each plain index in the state it loads"):
    withAspenCluster(1, settings = inMode): cluster =>
      putPlain(cluster, "left-on-disk", 1)
      admin(cluster).prepareCreate("docs").get()
      cluster.stopNode(0, await = false)
      LogCapture(classOf[AspenPlainIndexWarning]): logged =>
        cluster.startNode(0)
        cluster.waitForGreen("left-on-disk")
        admin(cluster).prepareCreate("more").get()
        val warnings = logged().filter(_.contains("left-on-disk"))
        warnings should have size 1
        warnings.head should (include(Mode) and include("is not in Aspen") and
          include("Reindex it into a new index, which will be in Aspen, and delete it") and not include "do NOT")
        logged().filter(m => m.contains("docs") || m.contains("more")) shouldBe empty

  // ---- Without a cluster ----

  private def providers(s: Settings): Seq[IndexSettingProvider] =
    new AspenPlugin(s).getAdditionalIndexSettingProviders(null).asScala.toSeq

  /** What each provider of a node of settings `node` adds to an index `name` of settings `s` */
  private def provided(node: Settings, name: String, s: Settings): Seq[Settings] =
    providers(node).map: p =>
      val b = Settings.builder()
      p.provideAdditionalSettings(name, null, null, false, null, Instant.now(), s, java.util.List.of(),
        IndexVersion.current(), b)
      b.build()

  test("the providers of the mode set no key twice, declare each, and keep them on failure indices"):
    val added = provided(inMode, "idx", settings("index.aspen.primary_searchable" -> false)).map(_.keySet.asScala)
    assert(added.map(_.size).sum == added.flatten.toSet.size)
    providers(inMode).zip(added).foreach: (p, keys) =>
      assert(keys.nonEmpty && keys.subsetOf(p.affectedSettings.asScala))
      assert(p.keepsSettingsOnFailureIndices)
    assert(provided(inMode, MetadataIndexTemplateService.VALIDATE_INDEX_NAME, Settings.EMPTY).forall(_.isEmpty))

  test("without the mode nothing of it is there"):
    assert(providers(Settings.EMPTY).size == 1)
    assert(!providers(Settings.EMPTY).head.keepsSettingsOnFailureIndices)
    assert(!providers(Settings.EMPTY).head.overrulesTemplateAndRequestSettings)
    assert(new AspenPlugin(Settings.EMPTY).getMappedActionFilters.isEmpty)
    new AspenPlugin(Settings.EMPTY).getRestoredIndexMetadataValidators.asScala.foreach(
      _.validate(null, metadata(), metadata()))
    succeed

  private def metadata(kv: (String, Any)*): IndexMetadata =
    IndexMetadata.builder("idx").settings(settings((Seq[(String, Any)](
      IndexMetadata.SETTING_VERSION_CREATED -> IndexVersion.current(), IndexMetadata.SETTING_NUMBER_OF_SHARDS -> 1,
      Replicas -> 0) ++ kv)*)).build()

  test("the follower of another cluster's index is refused, though its leader is in Aspen"):
    val aspen = Seq("index.aspen.enabled" -> true, "index.store.type" -> "aspen",
      "index.allocation.existing_shards_allocator" -> "aspen")
    val leader = metadata(aspen*)
    val follower = metadata((aspen :+ ("index.xpack.ccr.following_index" -> true))*)
    def check(restored: IndexMetadata): Unit =
      new AspenPlugin(inMode).getRestoredIndexMetadataValidators.asScala.foreach(_.validate(null, leader, restored))
    check(leader)
    val m = intercept[IllegalArgumentException](check(follower)).getMessage
    m should (include(Mode) and include("cross-cluster replication"))

object AspenEveryIndexSuite:
  private[elasticsearch] val ManagedIndex = ".aspen-managed-1"
  private[elasticsearch] val SystemStream = ".aspen-stream"

  /** What a failure store needs of modules that are not on the test classpath: the field type of its error messages,
    * and the cluster feature that turns failure stores on (`FailureStoreFeature`)
    */
  class FailureStorePlugin extends Plugin with MapperPlugin:
    override def getMappers: java.util.Map[String, Mapper.TypeParser] =
      java.util.Map.of("match_only_text", TextFieldMapper.PARSER)

  /** Found through `META-INF/services`, and used only on nodes that have the plugin, as its constructor takes that */
  class FailureStoreFeature(plugin: FailureStorePlugin) extends FeatureSpecification:
    override def getFeatures: java.util.Set[NodeFeature] =
      java.util.Set.of(DataStream.DATA_STREAM_FAILURE_STORE_FEATURE)

  /** System indices that ask for replicas that expand */
  class SystemPlugin extends Plugin with SystemIndexPlugin:
    override def getFeatureName: String = "aspen-test"
    override def getFeatureDescription: String = "system indices of a test"

    override def getSystemIndexDescriptors(settings: Settings): java.util.Collection[SystemIndexDescriptor] =
      java.util.List.of(
        SystemIndexDescriptor.builder().setIndexPattern(".aspen-managed-*").setPrimaryIndex(ManagedIndex)
          .setDescription("managed").setOrigin("aspen-test")
          .setMappings("""{"_meta": {"version": "1.0.0", "managed_index_mappings_version": 1}}""")
          .setSettings(Settings.builder().put("index.auto_expand_replicas", "0-1").put("index.hidden", true).build())
          .build(),
        SystemIndexDescriptor.builder().setIndexPattern(".aspen-unmanaged-*").setDescription("unmanaged")
          .setType(SystemIndexDescriptor.Type.INTERNAL_UNMANAGED).build())

    override def getSystemDataStreamDescriptors: java.util.Collection[SystemDataStreamDescriptor] =
      val template = ComposableIndexTemplate.builder().indexPatterns(java.util.List.of(SystemStream))
        .template(Template.builder().settings(Settings.builder().put("index.auto_expand_replicas", "0-1")))
        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate()).build()
      java.util.List.of(new SystemDataStreamDescriptor(SystemStream, "a stream",
        SystemDataStreamDescriptor.Type.INTERNAL, template, java.util.Map.of(), java.util.List.of(), "aspen-test",
        ExecutorNames.DEFAULT_SYSTEM_DATA_STREAM_THREAD_POOLS))
