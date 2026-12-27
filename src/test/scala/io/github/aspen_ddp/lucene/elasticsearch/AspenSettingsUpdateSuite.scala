package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import org.apache.logging.log4j.{Level, LogManager}
import org.elasticsearch.action.admin.cluster.reroute.{ClusterRerouteRequest, TransportClusterRerouteAction}
import org.elasticsearch.action.admin.indices.settings.put.{TransportUpdateSettingsAction, UpdateSettingsRequest}
import org.elasticsearch.cluster.health.ClusterHealthStatus
import org.elasticsearch.cluster.metadata.{IndexMetadata, ProjectId, ProjectMetadata}
import org.elasticsearch.cluster.routing.UnassignedInfo.AllocationStatus
import org.elasticsearch.cluster.routing.allocation.command.AllocateStalePrimaryAllocationCommand
import org.elasticsearch.cluster.{ClusterState, ClusterStateUpdateTask}
import org.elasticsearch.common.logging.Loggers
import org.elasticsearch.common.settings.{IndexScopedSettings, Settings}
import org.scalatest.Assertion

import java.nio.file.Files
import java.util.concurrent.{CompletableFuture, TimeUnit}
import scala.concurrent.duration.*

/** An Aspen index keeps the store type and the existing-shards allocator that make it one: a settings update that would
  * remove or change either is refused, with the cluster state in Aspen or not, and any other update works
  */
class AspenSettingsUpdateSuite extends AspenElasticsearchSuite:
  // It warns of each update refused
  Loggers.setLevel(LogManager.getLogger(classOf[IndexScopedSettings]), Level.OFF)

  private val Store = "index.store.type"
  private val Allocator = "index.allocation.existing_shards_allocator"
  private val Enabled = "index.aspen.enabled"
  private val Filter = "index.routing.allocation.require._name"

  private def settings(kv: (String, Any)*): Settings =
    val b = Settings.builder()
    kv.foreach((k, v) => if v == null then b.putNull(k) else b.put(k, v.toString))
    b.build()

  private val inMode = settings("aspen.cluster_state.enabled" -> true,
    "aspen.cluster_state.heartbeat_frequency" -> "3s")

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private def admin(cluster: TestCluster) = cluster.client().admin().indices()

  private def metadata(cluster: TestCluster, index: String): IndexMetadata =
    cluster.state().metadata.getProject(ProjectId.DEFAULT).index(index)

  private def update(cluster: TestCluster, index: String, reopen: Boolean, kv: (String, Any)*): Unit =
    val request = new UpdateSettingsRequest(settings(kv*), index)
    request.reopen(reopen)
    cluster.client().execute(TransportUpdateSettingsAction.TYPE, request).actionGet(timeout)
      .isAcknowledged shouldBe true: Unit

  /** The update is refused with a message naming each of `named`, and changes nothing */
  private def assertRefused(cluster: TestCluster, index: String, reopen: Boolean, change: Seq[(String, Any)],
                            named: String*): Assertion =
    withClue(s"$change on $index, reopen=$reopen: "):
      val before = metadata(cluster, index)
      val e = intercept[Exception](update(cluster, index, reopen, change*))
      val message = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")
      named.foreach(n => message should include(n))
      metadata(cluster, index).getSettings shouldBe before.getSettings
      metadata(cluster, index).getState shouldBe before.getState

  private def assertNoLocalData(cluster: TestCluster, index: String): Assertion =
    for
      node <- cluster.running
      path <- cluster.shardPaths(node, index, 0)
      folder <- Seq("index", "translog")
    do
      withClue(s"$index: ")(Files.exists(path.resolve(folder)) shouldBe false)
    succeed

  /** Each change that would take a mark from an index, and the mark that the refusal names */
  private val changes = Seq[((String, Any), String)]((Store -> null) -> Store, ("index.store.*" -> null) -> Store,
    (Store -> "") -> Store, (Store -> "fs") -> Store, ("index.allocation.*" -> null) -> Allocator)

  /** A setting that is not dynamic. With `reopen`, only an update that has one reopens the index, and only then do the
    * wildcards of the update take settings that are not dynamic
    */
  private val static = "index.codec" -> "best_compression"

  for (mode, node) <- Seq("in Aspen" -> inMode, "on disk" -> Settings.EMPTY) do
    atest(s"with the cluster state $mode, an update cannot take the store type or the allocator from an Aspen index"):
      withAspenCluster(1, settings = node): cluster =>
        create(cluster, "open", aspenIndex(1))
        create(cluster, "closed", aspenIndex(1))
        for name <- Seq("open", "closed") do
          indexDocs(cluster, name, 0 until 5)
        admin(cluster).prepareClose("closed").get()
        // Its shard has never been assigned: with another store it would start, empty, on the node's disk
        admin(cluster).prepareCreate("never").setSettings(aspenIndex(1, Filter -> "nobody"))
          .setWaitForActiveShards(0).get()
        for
          (index, reopen) <- Seq("open" -> true, "never" -> true, "closed" -> false, "closed" -> true)
          (change, mark) <- changes
        do
          assertRefused(cluster, index, reopen, Seq(static, change), mark, Enabled)
        // These take more than a mark, and Elasticsearch may be the one that refuses them
        for (index, reopen) <- Seq("open" -> true, "never" -> true, "closed" -> false) do
          assertRefused(cluster, index, reopen, Seq(static, "index.*" -> null))
          assertRefused(cluster, index, reopen, Seq(static, "*" -> null))
          assertRefused(cluster, index, reopen, Seq(Enabled -> null), Enabled)
          assertRefused(cluster, index, reopen, Seq(Enabled -> false), Enabled)
          assertRefused(cluster, index, reopen, Seq(Allocator -> null), Allocator)

        admin(cluster).prepareOpen("closed").get()
        update(cluster, "never", reopen = false, Filter -> null)
        cluster.waitForGreen("never")
        indexDocs(cluster, "never", 0 until 5)
        for name <- Seq("open", "closed", "never") do
          cluster.waitForGreen(name)
          assertNoLocalData(cluster, name)
        if node eq inMode then
          // The machine is lost, and nothing with it
          cluster.stopNode(0, await = false)
          cluster.wipeNode(0)
          cluster.startNode(0)
        for name <- Seq("open", "closed", "never") do
          cluster.waitForGreen(name)
          withClue(s"$name: ")(count(cluster, name) shouldBe 5)
        succeed

  atest("other updates of an Aspen index work, by wildcard, on a closed index and with reopen"):
    withAspenCluster(1): cluster =>
      create(cluster, "docs", aspenIndex(1, "index.aspen.primary_searchable" -> "true",
        "index.aspen.replica_fallback_poll_interval" -> "20s"))
      indexDocs(cluster, "docs", 0 until 5)
      def setting(key: String) = metadata(cluster, "docs").getSettings.get(key)
      // A wildcard leaves the final settings, so an index stays an Aspen index, and separated or not
      update(cluster, "docs", reopen = true, static, "index.aspen.*" -> null)
      setting("index.aspen.replica_fallback_poll_interval") shouldBe null
      setting(Enabled) shouldBe "true"
      setting("index.aspen.primary_searchable") shouldBe "true"
      update(cluster, "docs", reopen = false, "index.refresh_interval" -> "2s")
      update(cluster, "docs", reopen = true, "index.codec" -> "default", Store -> "aspen")
      setting("index.codec") shouldBe "default"
      // Without a setting that reopens the index, a wildcard takes the dynamic ones alone
      update(cluster, "docs", reopen = true, "index.store.*" -> null, "index.allocation.*" -> null)
      update(cluster, "docs", reopen = false, "index.refresh_*" -> null)
      setting("index.refresh_interval") shouldBe null
      AspenStoreSettings.isAspen(metadata(cluster, "docs").getSettings) shouldBe true
      admin(cluster).prepareClose("docs").get()
      update(cluster, "docs", reopen = false, "index.codec" -> null, "index.unassigned.*" -> null)
      setting("index.codec") shouldBe null
      admin(cluster).prepareOpen("docs").get()
      cluster.waitForGreen("docs")
      indexDocs(cluster, "docs", 5 until 8)
      count(cluster, "docs") shouldBe 8
      assertNoLocalData(cluster, "docs")

  /** Removes setting `key` of `index` in the cluster state, past every check, as an update could before it was refused.
    * No node may hold a shard of the index
    */
  private def drop(cluster: TestCluster, index: String, key: String): Unit =
    val done = CompletableFuture[Unit]()
    cluster.clusterService(cluster.master).submitUnbatchedStateUpdateTask("lose a mark", new ClusterStateUpdateTask:
      override def execute(state: ClusterState): ClusterState =
        val project = state.metadata.getProject(ProjectId.DEFAULT)
        val old = project.index(index)
        val fewer = Settings.builder().put(old.getSettings)
        fewer.remove(key)
        ClusterState.builder(state).putProjectMetadata(ProjectMetadata.builder(project)
          .put(IndexMetadata.builder(old).settings(fewer).settingsVersion(old.getSettingsVersion + 1))).build()
      override def onFailure(e: Exception): Unit = done.completeExceptionally(e): Unit
      override def clusterStateProcessed(before: ClusterState, after: ClusterState): Unit = done.complete(()): Unit)
    done.get(30, TimeUnit.SECONDS)

  atest("an index that lost a mark stops no node from starting, and the remedy in the warning brings it back whole"):
    withAspenCluster(1, settings = inMode): cluster =>
      for name <- Seq("whole", "no-store", "no-allocator", "neither") do
        create(cluster, name, aspenIndex(1))
        indexDocs(cluster, name, 0 until 5)
      // Off the node while the mark goes, as they are when a node loads a state written earlier
      for (name, keys) <- Seq("no-store" -> Seq(Store), "no-allocator" -> Seq(Allocator),
          "neither" -> Seq(Store, Allocator)) do
        update(cluster, name, reopen = true, static, Filter -> "nobody")
        shardsOf(cluster, name).exists(_.assignedToNode) shouldBe false
        keys.foreach(drop(cluster, name, _))
      cluster.stopNode(0, await = false)
      LogCapture(classOf[AspenPlainIndexWarning]): logged =>
        cluster.startNode(0)
        cluster.waitForGreen("whole")
        def warning(index: String): String =
          val Seq(only) = logged().filter(_.contains(s"[$index/")): @unchecked
          only should (include("Its data is in Aspen") and include("do NOT delete it or reindex it"))
          only should not include "Reindex it into"
          only
        warning("no-store") should (include(s"lacks $Store: aspen.") and include("reopen=true") and
          not include Allocator)
        warning("no-allocator") should (include(s"lacks $Allocator: aspen.") and include("allocate_stale_primary") and
          include("index_settings") and not include Store)
        warning("neither") should (include(s"lacks $Store: aspen and $Allocator: aspen.") and include("reopen=true") and
          include("allocate_stale_primary") and include("index_settings"))
        for name <- Seq("no-allocator", "neither") do
          warning(name) should (include("NEVER use allocate_empty_primary: it erases the data in Aspen") and
            include("If no node has it, leave the index as it is") and
            include("make sure that the node that last held the primary is stopped or back in the cluster"))
      count(cluster, "whole") shouldBe 5
      metadata(cluster, "no-store").getSettings.get(Store) shouldBe null
      metadata(cluster, "no-allocator").getSettings.get(Allocator) shouldBe null

      // An update of another setting is applied, and the shards are tried
      for name <- Seq("no-store", "no-allocator") do
        update(cluster, name, reopen = false, Filter -> null)
      // Its data is where the store type no longer points: the shard fails, and nothing is written in its place
      eventually(30.seconds)(shardsOf(cluster, "no-store").head.unassignedInfo match
        case null => false
        case info => info.failedAllocations > 0) shouldBe true
      shardsOf(cluster, "no-store").exists(_.active) shouldBe false
      update(cluster, "no-store", reopen = true, Store -> "aspen")
      cluster.waitForGreen("no-store")
      count(cluster, "no-store") shouldBe 5
      // Its store is Aspen, but Elasticsearch's own allocator looks for the shard on the nodes' disks
      eventually(30.seconds)(shardsOf(cluster, "no-allocator").head.unassignedInfo.lastAllocationStatus ==
        AllocationStatus.NO_VALID_SHARD_COPY) shouldBe true
      cluster.waitForStatus("no-allocator", ClusterHealthStatus.RED)

      // The remedy for a lost allocator: the primary by force, then a snapshot, restored with the allocator
      update(cluster, "neither", reopen = false, Filter -> null)
      // Without reopen
      admin(cluster).prepareClose("neither").get()
      update(cluster, "neither", reopen = false, Store -> "aspen")
      admin(cluster).prepareOpen("neither").setWaitForActiveShards(0).get()
      val snapshots = cluster.client().admin().cluster()
      snapshots.preparePutRepository(timeout, timeout, "repo").setType("fs")
        .setSettings(settings("location" -> cluster.repoPath.resolve("aspen"))).get()
      for name <- Seq("no-allocator", "neither") do
        val stale = new ClusterRerouteRequest(timeout, timeout).add(
          new AllocateStalePrimaryAllocationCommand(name, 0, cluster.nodeName(0), true, ProjectId.DEFAULT))
        cluster.client().execute(TransportClusterRerouteAction.TYPE, stale).actionGet(timeout)
        cluster.waitForGreen(name)
        snapshots.prepareCreateSnapshot(timeout, "repo", s"snap-$name").setIndices(name).setWaitForCompletion(true)
          .get().getSnapshotInfo.failedShards shouldBe 0
        val restored = s"restored-$name"
        snapshots.prepareRestoreSnapshot(timeout, "repo", s"snap-$name").setIndices(name)
          .setRenamePattern("(.+)").setRenameReplacement("restored-$1")
          .setIndexSettings(settings(Allocator -> "aspen")).setWaitForCompletion(true).get()
          .getRestoreInfo.failedShards shouldBe 0
        cluster.waitForGreen(restored)
        AspenStoreSettings.isAspen(metadata(cluster, restored).getSettings) shouldBe true
        count(cluster, restored) shouldBe 5
        assertNoLocalData(cluster, restored)
        admin(cluster).prepareDelete(name).get().isAcknowledged shouldBe true

      // Each comes back by itself now, the machine lost, as every Aspen index does
      cluster.stopNode(0, await = false)
      cluster.wipeNode(0)
      cluster.startNode(0)
      for name <- Seq("whole", "no-store", "restored-no-allocator", "restored-neither") do
        cluster.waitForGreen(name)
        withClue(s"$name: ")(count(cluster, name) shouldBe 5)
      succeed
