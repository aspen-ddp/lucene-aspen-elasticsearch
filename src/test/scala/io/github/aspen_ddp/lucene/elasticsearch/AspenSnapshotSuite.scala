package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenIndex
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.common.settings.Settings

import java.nio.file.Files
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.Try

/** Snapshots of Aspen indices, and restores under a new name and over the closed original, through a file system
  * repository. The disk threshold decider is enabled here, so a restore's shard size gate is exercised
  */
class AspenSnapshotSuite extends AspenElasticsearchSuite:
  private val Shards = 2

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private val diskDecider = Settings.builder().put("cluster.routing.allocation.disk.threshold_enabled", true).build()

  private def repository(cluster: TestCluster): Unit =
    cluster.client(cluster.master).admin().cluster().preparePutRepository(timeout, timeout, "repo").setType("fs")
      .setSettings(Settings.builder().put("location", cluster.repoPath.resolve("aspen").toString)).get()
      .isAcknowledged shouldBe true

  private def snapshot(cluster: TestCluster, name: String, indices: String*): Unit =
    val info = cluster.client(cluster.master).admin().cluster().prepareCreateSnapshot(timeout, "repo", name)
      .setIndices(indices*).setWaitForCompletion(true).get().getSnapshotInfo
    withClue(info.shardFailures()):
      info.failedShards shouldBe 0
      info.successfulShards should be > 0

  private def restore(cluster: TestCluster, name: String, settings: Settings = Settings.EMPTY,
                      rename: Option[(String, String)] = None, indices: Seq[String] = Seq.empty): Unit =
    val r = cluster.client(cluster.master).admin().cluster().prepareRestoreSnapshot(timeout, "repo", name)
      .setWaitForCompletion(true).setIndexSettings(settings)
    if indices.nonEmpty then r.setIndices(indices*)
    rename.foreach: (pattern, replacement) =>
      r.setRenamePattern(pattern).setRenameReplacement(replacement)
    val info = r.get().getRestoreInfo
    info.failedShards shouldBe 0

  /** The messages of the exception `request` fails with and its causes, one per line */
  private def messages(request: => Any): String =
    val e = intercept[Exception](request)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  private def primaryRole(cluster: TestCluster, index: String): ShardRouting.Role =
    shardsOf(cluster, index).find(_.primary).get.role

  private def settingOf(cluster: TestCluster, index: String, key: String): String =
    cluster.client(cluster.master).admin().indices().prepareGetSettings(timeout, index).get().getSetting(index, key)

  atest("a snapshot restores under a new name and over the closed original, as Aspen indices"):
    withAspenCluster(2, settings = diskDecider): cluster =>
      repository(cluster)
      create(cluster, "source", aspenIndex(Shards))
      indexDocs(cluster, "source", 0 until 30)
      snapshot(cluster, "snap", "source")
      indexDocs(cluster, "source", 30 until 40)

      restore(cluster, "snap", rename = Some("source" -> "copy"))
      cluster.waitForGreen("copy")
      settingOf(cluster, "copy", "index.store.type") shouldBe "aspen"
      settingOf(cluster, "copy", "index.allocation.existing_shards_allocator") shouldBe "aspen"
      count(cluster, "copy") shouldBe 30
      indexDocs(cluster, "copy", 100 until 105)
      count(cluster, "copy") shouldBe 35
      val copyUUID = cluster.indexUUID("copy")
      copyUUID should not be cluster.indexUUID("source")
      for shard <- 0 until Shards do
        val name = AspenDirectoryFactory.indexName(copyUUID, shard)
        Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)).get.name shouldBe name
        val owner = cluster.nodeOf("copy", shard)
        for path <- cluster.shardPaths(owner, "copy", shard); folder <- Seq("index", "translog") do
          withClue(s"copy[$shard] $folder on ${cluster.nodeName(owner)}: "):
            Files.exists(path.resolve(folder)) shouldBe false

      val sourceUUID = cluster.indexUUID("source")
      cluster.client(cluster.master).admin().indices().prepareClose("source").get().isAcknowledged shouldBe true
      restore(cluster, "snap", indices = Seq("source"))
      cluster.waitForGreen("source")
      cluster.indexUUID("source") shouldBe sourceUUID
      count(cluster, "source") shouldBe 30
      indexDocs(cluster, "source", 200 until 205)
      count(cluster, "source") shouldBe 35

  atest("Review Focus 5: a restore that turns index.aspen.enabled off or on is refused"):
    withAspenCluster(2): cluster =>
      repository(cluster)
      create(cluster, "aspen", aspenIndex(1))
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0)
        .build())
      snapshot(cluster, "snap", "aspen", "plain")
      // Refused by Elasticsearch's restore (index.aspen.enabled is UnmodifiableOnRestore), before any index is made
      val refused = "cannot modify setting [index.aspen.enabled] on restore"
      messages(restore(cluster, "snap", Settings.builder().put("index.aspen.enabled", false).build(),
        rename = Some("aspen" -> "aspen-off"), indices = Seq("aspen"))) should include(refused)
      messages(restore(cluster, "snap", Settings.builder().put("index.aspen.enabled", true).build(),
        rename = Some("plain" -> "plain-on"), indices = Seq("plain"))) should include(refused)
      messages(cluster.client(cluster.master).admin().cluster().prepareRestoreSnapshot(timeout, "repo", "snap")
        .setIndices("aspen").setRenamePattern("aspen").setRenameReplacement("aspen-removed")
        .setIgnoreIndexSettings("index.aspen.enabled").setWaitForCompletion(true).get()) should
        include("cannot remove setting [index.aspen.enabled] on restore")
      cluster.client(cluster.master).admin().indices().prepareGetIndex(timeout).get().indices().toSet shouldBe
        Set("aspen", "plain")

  atest("a restore changing or removing an Aspen index's store type or allocator is refused and creates nothing"):
    withAspenCluster(2): cluster =>
      repository(cluster)
      create(cluster, "aspen", aspenIndex(1))
      snapshot(cluster, "snap", "aspen")
      messages(restore(cluster, "snap", Settings.builder().put("index.store.type", "fs").build(),
        rename = Some("aspen" -> "aspen-fs"), indices = Seq("aspen"))) should
        (include("cannot restore index [aspen]") and include("index.store.type") and include("[fs]"))
      messages(cluster.client(cluster.master).admin().cluster().prepareRestoreSnapshot(timeout, "repo", "snap")
        .setIndices("aspen").setRenamePattern("aspen").setRenameReplacement("aspen-no-store")
        .setIgnoreIndexSettings("index.store.type").setWaitForCompletion(true).get()) should
        include("index.store.type")
      messages(restore(cluster, "snap", Settings.builder()
        .put("index.allocation.existing_shards_allocator", "gateway_allocator").build(),
        rename = Some("aspen" -> "aspen-gateway"), indices = Seq("aspen"))) should
        include("index.allocation.existing_shards_allocator [gateway_allocator]")
      messages(cluster.client(cluster.master).admin().cluster().prepareRestoreSnapshot(timeout, "repo", "snap")
        .setIndices("aspen").setRenamePattern("aspen").setRenameReplacement("aspen-no-allocator")
        .setIgnoreIndexSettings("index.allocation.*").setWaitForCompletion(true).get()) should
        include("index.allocation.existing_shards_allocator")
      cluster.waitForGreen("aspen")
      cluster.client(cluster.master).admin().indices().prepareGetIndex(timeout).get().indices().toSet shouldBe
        Set("aspen")

  atest("a restore separates an Aspen index, and joins it again"):
    withAspenCluster(2): cluster =>
      repository(cluster)
      create(cluster, "joined", aspenIndex(1))
      indexDocs(cluster, "joined", 0 until 20)
      snapshot(cluster, "before", "joined")
      restore(cluster, "before", Settings.builder().put("index.aspen.primary_searchable", false)
        .put("index.number_of_replicas", 1).put("index.write.wait_for_active_shards", 0).build(),
        rename = Some("joined" -> "separated"))
      cluster.waitForGreen("separated")
      primaryRole(cluster, "separated") shouldBe ShardRouting.Role.INDEX_ONLY
      count(cluster, "separated") shouldBe 20
      indexDocs(cluster, "separated", 20 until 25)
      count(cluster, "separated") shouldBe 25

      snapshot(cluster, "after", "separated")
      cluster.client(cluster.master).admin().indices().prepareClose("separated").get().isAcknowledged shouldBe true
      restore(cluster, "after", Settings.builder().put("index.aspen.primary_searchable", true).build())
      cluster.waitForGreen("separated")
      primaryRole(cluster, "separated") shouldBe ShardRouting.Role.DEFAULT
      count(cluster, "separated") shouldBe 25

  atest("a restore that separates a 0-replica index is refused and creates nothing"):
    withAspenCluster(2): cluster =>
      repository(cluster)
      create(cluster, "aspen", aspenIndex(1))
      snapshot(cluster, "snap", "aspen")
      messages(restore(cluster, "snap", Settings.builder().put("index.aspen.primary_searchable", false).build(),
        rename = Some("aspen" -> "aspen-separated"), indices = Seq("aspen"))) should
        include(AspenStoreSettings.SeparatedWithoutReplicasMessage)
      cluster.client(cluster.master).admin().indices().prepareGetIndex(timeout).get().indices().toSet shouldBe
        Set("aspen")

  atest("a restore of a plain index changing its store type still succeeds, unless to aspen"):
    withAspenCluster(2): cluster =>
      repository(cluster)
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0)
        .build())
      snapshot(cluster, "snap", "plain")
      messages(restore(cluster, "snap", Settings.builder().put("index.store.type", "aspen").build(),
        rename = Some("plain" -> "plain-aspen"), indices = Seq("plain"))) should include("index.aspen.enabled")
      restore(cluster, "snap", Settings.builder().put("index.store.type", "niofs").build(),
        rename = Some("plain" -> "plain-niofs"), indices = Seq("plain"))
      cluster.waitForGreen("plain-niofs")
      settingOf(cluster, "plain-niofs", "index.store.type") shouldBe "niofs"
