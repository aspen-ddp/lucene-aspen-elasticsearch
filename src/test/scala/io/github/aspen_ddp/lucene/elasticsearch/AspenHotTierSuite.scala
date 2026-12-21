package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, DirectoryOptions}
import io.github.aspen_ddp.lucene.impl.LocalMirror
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.{aspenIndex, count, indexDocs, move, waitForSettled}
import org.apache.lucene.store.{Directory, FilterDirectory}
import org.elasticsearch.cluster.{ClusterInfoServiceUtils, InternalClusterInfoService, MockInternalClusterInfoService}
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.cluster.ClusterInfoService
import org.elasticsearch.common.Priority
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.TimeValue
import org.elasticsearch.indices.IndicesService

import java.io.IOException
import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** The hot/warm lifecycle on a cluster: nodes 0 and 1 are hot (`node.roles: master, data_hot, data_content`; node 1
  * by `aspen.node.tier: hot` over warm roles), node 2 warm (`master, data_warm, data_content`), and each index is
  * placed by `index.routing.allocation.include._name` (a list of names matches any; `DataTierAllocationDecider` is
  * x-pack). A hot node mirrors its shards under their shard folders, a warm node reads Aspen; a shard moving between
  * them, a deleted index and a node restarted on another tier leave no mirror behind.
  * These are the serve-first tests (the default)
  *
  * Downloads are held with `LocalMirror.beforeAnyFile`, for the files of the test's own index only (other suites'
  * mirrors share the JVM). The hook runs on the directories' `ExecutionContext`, which here is the suite's serial one,
  * the in-memory Aspen system's own: blocking it would stall Aspen. So a held download fails instead, and the mirror
  * retries it after its back-off once the hold is lifted
  */
class AspenHotTierSuite extends AspenElasticsearchSuite:
  /** Short leases, so a crashed node's `write.lock` is free a few seconds after its renewals stop */
  private val hotOptions: DirectoryOptions =
    clusterOptions().copy(leaseRenewInterval = 200.millis, leaseExpiry = 3.seconds, lockWait = 4.seconds)

  private val Hot = Seq(0, 1)
  private val Warm = 2
  private val HotNames = Hot.map(i => s"node-$i").mkString(",")
  private val WarmName = s"node-$Warm"

  private val Docs = 200

  private def roles(tier: String): Seq[String] = Seq("master", s"data_$tier", "data_content")

  /** Node `i`'s settings: its roles by `roleTier(i)` (by default its place), and node 1 hot by `aspen.node.tier` over
    * warm roles
    */
  private def tierSettings(roleTier: Int => String)(i: Int): Settings =
    val b = Settings.builder().putList("node.roles", roles(roleTier(i)).asJava)
    if i == 1 then b.put(AspenNodeSettings.NodeTier.getKey, "hot")
    b.build()

  private def place(i: Int): String = if Hot.contains(i) then "hot" else "warm"

  private def withTiers[T](roleTier: Int => String = place,
                           plugins: Seq[Class[? <: org.elasticsearch.plugins.Plugin]] = Seq.empty,
                           settings: Settings = Settings.EMPTY)
                          (body: TestCluster => T) =
    // Node 1 is hot by its setting over warm roles, wherever `roleTier` puts it
    withAspenCluster(3, hotOptions, nodeSettings = tierSettings(i => if i == 1 then "warm" else roleTier(i)),
      plugins = plugins, settings = settings)(body)

  /** The names of the nodes of `tier` */
  private def names(tier: String): String = if tier == "hot" then HotNames else WarmName

  /** One shard, no replica, placed on the `tier` nodes */
  private def tierIndex(tier: String): Settings =
    aspenIndex(1, "index.number_of_replicas" -> "0", "index.routing.allocation.include._name" -> names(tier))

  /** Creates `index` on the `tier` nodes with `Docs` documents in two flushed commits */
  private def create(cluster: TestCluster, index: String, tier: String): Unit =
    AspenClusterOps.create(cluster, index, tierIndex(tier))
    for batch <- 0 until 2 do
      indexDocs(cluster, index, batch * Docs / 2 until (batch + 1) * Docs / 2)
      cluster.client().admin().indices().prepareFlush(index).setForce(true).setWaitIfOngoing(true).get()

  /** Sets `index`'s placement to the `tier` nodes and waits until its shard has settled there */
  private def moveTo(cluster: TestCluster, index: String, tier: String): Unit =
    cluster.client().admin().indices().prepareUpdateSettings(index)
      .setSettings(Settings.builder().put("index.routing.allocation.include._name", names(tier))).get()
    waitForSettled(cluster, index)
    val node = cluster.nodeOf(index, 0)
    withClue(s"$index's shard is on ${cluster.nodeName(node)}: "):
      (if tier == "hot" then Hot.contains(node) else node == Warm) shouldBe true

  /** The `AspenDirectory` of `index`'s shard on `node`, waiting for its open */
  private def directory(cluster: TestCluster, node: Int, index: String): AspenDirectory =
    val indices = cluster.node(node).injector().getInstance(classOf[IndicesService])
    val shard = indices.indexServiceSafe(cluster.state().metadata.getProject(ProjectId.DEFAULT).index(index).getIndex)
      .getShard(0)
    def aspen(d: Directory): AspenDirectory =
      FilterDirectory.unwrap(d) match
        case p: AspenPendingDirectory => aspen(p.directory)
        case d: AspenDirectory => d
        case other => fail(s"$index's directory on ${cluster.nodeName(node)} is a ${other.getClass.getName}")
    aspen(shard.store().directory())

  /** Where `node` keeps the mirror of `index`'s shard */
  private def mirrorFolder(cluster: TestCluster, node: Int, index: String): Path =
    val paths = cluster.shardPaths(node, index, 0)
    paths should have size 1
    paths.head.resolve(AspenMirrors.Folder)

  /** The trash folder under `node`'s data path */
  private def trashFolder(cluster: TestCluster, node: Int): Path =
    AspenMirrors.trash(cluster.node(node).getNodeEnvironment.dataPaths().head.path)

  private def isEmptyOrAbsent(dir: Path): Boolean =
    !Files.exists(dir) || {
      val listing = Files.list(dir)
      try !listing.iterator.hasNext
      finally listing.close()
    }

  /** The file ids of `index`'s shard, read through its directory on `node` */
  private def fileIds(cluster: TestCluster, node: Int, index: String): Set[UUID] =
    val dir = directory(cluster, node, index)
    dir.lookupEntries(dir.listAll().toSeq).values.map(_.fileId).toSet

  /** Polls `condition` until it holds, failing after `timeout` */
  private def eventually(timeout: FiniteDuration, what: => String)(condition: => Boolean): Unit =
    withClue(s"$what did not happen within $timeout: "):
      AspenClusterOps.eventually(timeout)(condition) shouldBe true

  /** Holds the downloads of the files `ids` (a set, or any test of a file id), after letting the first `pass` of them
    * through, until `release`: each held download fails (see the class comment), counted in `held`
    */
  private final class DownloadHold(ids: UUID => Boolean, pass: Int = 0):
    val held = new AtomicInteger
    private val passed = new AtomicInteger
    @volatile private var holding = true

    def release(): Unit = holding = false

    LocalMirror.beforeAnyFile = id =>
      if holding && ids(id) && passed.incrementAndGet() > pass then
        held.incrementAndGet()
        throw new IOException(s"test: the download of $id is held")

  /** Runs `body` with downloads of `ids` held, and lifts the hook whatever happens */
  private def holdingDownloads[T](ids: UUID => Boolean, pass: Int = 0)(body: DownloadHold => T): T =
    val hold = new DownloadHold(ids, pass)
    try body(hold)
    finally
      hold.release()
      LocalMirror.beforeAnyFile = _ => ()

  atest("a shard on a hot node mirrors under its shard folder; on a warm node it does not"):
    withTiers(): cluster =>
      create(cluster, "hot", "hot")
      create(cluster, "warm", "warm")
      val hot = cluster.nodeOf("hot", 0)
      Hot should contain(hot)
      cluster.nodeOf("warm", 0) shouldBe Warm
      val hotDir = directory(cluster, hot, "hot")
      hotDir.localMirror should not be empty
      hotDir.waitUntilLocal(60.seconds) shouldBe true
      hotDir.localBytes should be > 0L
      val folder = mirrorFolder(cluster, hot, "hot")
      Files.isDirectory(folder) shouldBe true
      isEmptyOrAbsent(folder) shouldBe false
      val warmDir = directory(cluster, Warm, "warm")
      warmDir.localMirror shouldBe empty
      warmDir.localBytes shouldBe 0L
      Files.exists(mirrorFolder(cluster, Warm, "warm")) shouldBe false
      count(cluster, "hot") shouldBe Docs
      count(cluster, "warm") shouldBe Docs

  atest("warm to hot: the relocation hands off without waiting for the download, and reads end local"):
    withTiers(): cluster =>
      create(cluster, "moving", "warm")
      val ids = fileIds(cluster, Warm, "moving")
      holdingDownloads(ids): hold =>
        // Green while every download of the shard's files is held
        moveTo(cluster, "moving", "hot")
        val hot = cluster.nodeOf("moving", 0)
        val dir = directory(cluster, hot, "moving")
        eventually(30.seconds, "a download of the moved shard reaching the hold")(hold.held.get > 0)
        dir.waitUntilLocal(200.millis) shouldBe false
        count(cluster, "moving") shouldBe Docs
        hold.release()
        // The held downloads are retried after their back-off
        dir.waitUntilLocal(120.seconds) shouldBe true
        dir.localBytes should be > 0L
        count(cluster, "moving") shouldBe Docs

  atest("hot to warm and index deletion remove the mirror folder, a move mid-download included"):
    withTiers(): cluster =>
      // Hot to warm, the mirror complete
      create(cluster, "cooled", "hot")
      val hot = cluster.nodeOf("cooled", 0)
      directory(cluster, hot, "cooled").waitUntilLocal(60.seconds) shouldBe true
      val cooledFolder = mirrorFolder(cluster, hot, "cooled")
      Files.isDirectory(cooledFolder) shouldBe true
      moveTo(cluster, "cooled", "warm")
      eventually(30.seconds, s"$cooledFolder deleted")(!Files.exists(cooledFolder))
      count(cluster, "cooled") shouldBe Docs

      // Warm to hot to warm, moved back while the download is under way: one file local, the others held
      create(cluster, "bounced", "warm")
      val ids = fileIds(cluster, Warm, "bounced")
      holdingDownloads(ids, pass = 1): hold =>
        moveTo(cluster, "bounced", "hot")
        val to = cluster.nodeOf("bounced", 0)
        val bouncedFolder = mirrorFolder(cluster, to, "bounced")
        eventually(30.seconds, "a download of the moved shard reaching the hold")(hold.held.get > 0)
        directory(cluster, to, "bounced").waitUntilLocal(200.millis) shouldBe false
        Files.isDirectory(bouncedFolder) shouldBe true
        moveTo(cluster, "bounced", "warm")
        hold.release()
        eventually(30.seconds, s"$bouncedFolder deleted")(!Files.exists(bouncedFolder))
        count(cluster, "bounced") shouldBe Docs

      // Index deletion
      create(cluster, "deleted", "hot")
      val node = cluster.nodeOf("deleted", 0)
      directory(cluster, node, "deleted").waitUntilLocal(60.seconds) shouldBe true
      val deletedFolder = mirrorFolder(cluster, node, "deleted")
      Files.isDirectory(deletedFolder) shouldBe true
      cluster.client().admin().indices().prepareDelete("deleted").get().isAcknowledged shouldBe true
      eventually(30.seconds, s"$deletedFolder deleted")(!Files.exists(deletedFolder))
      Hot.foreach(n => eventually(30.seconds, s"${cluster.nodeName(n)}'s trash emptied")(
        isEmptyOrAbsent(trashFolder(cluster, n))))
      succeed

  atest("a restarted hot node reuses its local files"):
    withTiers(): cluster =>
      create(cluster, "kept", "hot")
      val node = cluster.nodeOf("kept", 0)
      // The shard's node is not the master, so the cluster keeps one while it is down
      val victim =
        if node != cluster.master then node
        else
          move(cluster, "kept", 0, node, Hot.find(_ != node).get)
          waitForSettled(cluster, "kept")
          cluster.nodeOf("kept", 0)
      victim should not be cluster.master
      // Pinned to the victim, so that the shard waits for it while it is down, and returns to it
      cluster.client().admin().indices().prepareUpdateSettings("kept")
        .setSettings(Settings.builder().put("index.routing.allocation.include._name", cluster.nodeName(victim))).get()
      waitForSettled(cluster, "kept")
      directory(cluster, victim, "kept").waitUntilLocal(60.seconds) shouldBe true

      def restartAndCheck(how: String)(stop: => Unit): Unit =
        stop
        cluster.startNode(victim)
        waitForSettled(cluster, "kept")
        withClue(s"after a $how: "):
          cluster.nodeOf("kept", 0) shouldBe victim
          val dir = directory(cluster, victim, "kept")
          dir.waitUntilLocal(60.seconds) shouldBe true
          dir.localMirror.get.downloadsStarted shouldBe 0L
          count(cluster, "kept") shouldBe Docs

      restartAndCheck("clean stop")(cluster.stopNode(victim))
      restartAndCheck("crash")(cluster.crashNode(victim))
      succeed

  atest("a node restarted from hot to warm deletes its leftover mirror"):
    // Node 0 is pinned by name, so the index's shard returns to it, but restarts warm (the roles are read again)
    val tiers = new AtomicReference(Map(0 -> "hot", 1 -> "hot", 2 -> "warm"))
    withTiers(i => tiers.get()(i)): cluster =>
      val node = 0
      AspenClusterOps.create(cluster, "leftover", aspenIndex(1, "index.number_of_replicas" -> "0",
        "index.routing.allocation.require._name" -> cluster.nodeName(node)))
      cluster.nodeOf("leftover", 0) shouldBe node
      indexDocs(cluster, "leftover", 0 until Docs)
      cluster.client().admin().indices().prepareFlush("leftover").setForce(true).setWaitIfOngoing(true).get()
      directory(cluster, node, "leftover").waitUntilLocal(60.seconds) shouldBe true
      val folder = mirrorFolder(cluster, node, "leftover")
      Files.isDirectory(folder) shouldBe true
      // Not the master while it restarts: the cluster keeps one
      if cluster.master == node then
        cluster.stopNode(node)
        cluster.startNode(node)
        waitForSettled(cluster, "leftover")
      cluster.master should not be node
      cluster.stopNode(node)
      tiers.updateAndGet(_.updated(node, "warm"))
      cluster.startNode(node)
      waitForSettled(cluster, "leftover")
      cluster.nodeOf("leftover", 0) shouldBe node
      directory(cluster, node, "leftover").localMirror shouldBe empty
      eventually(30.seconds, s"$folder deleted")(!Files.exists(folder))
      eventually(30.seconds, "the trash emptied")(isEmptyOrAbsent(trashFolder(cluster, node)))
      count(cluster, "leftover") shouldBe Docs

  atest("the cluster info records a mirrored shard's local size"):
    // The cluster info collects store sizes only with the disk threshold decider on (the watermarks are 1 byte free,
    // so that it never interferes)
    val diskThreshold = Settings.builder()
      .put("cluster.routing.allocation.disk.threshold_enabled", true)
      .put("cluster.routing.allocation.disk.watermark.low", "1b")
      .put("cluster.routing.allocation.disk.watermark.high", "1b")
      .put("cluster.routing.allocation.disk.watermark.flood_stage", "1b")
      .put("cluster.routing.allocation.disk.watermark.flood_stage.frozen", "1b")
      .build()
    withTiers(plugins = Seq(classOf[MockInternalClusterInfoService.TestPlugin]), settings = diskThreshold): cluster =>
      create(cluster, "hot", "hot")
      create(cluster, "warm", "warm")
      directory(cluster, cluster.nodeOf("hot", 0), "hot").waitUntilLocal(60.seconds) shouldBe true
      val infoService = cluster.node(cluster.master).injector().getInstance(classOf[ClusterInfoService])
        .asInstanceOf[InternalClusterInfoService]
      val info = ClusterInfoServiceUtils.refresh(infoService)
      def size(index: String): Long =
        val shardId = cluster.state().routingTable(ProjectId.DEFAULT).index(index).shard(0).shardId
        Option(info.getShardSize(shardId, true)).map(_.longValue).getOrElse(fail(s"no size for $index"))
      size("hot") should be > 0L
      size("warm") shouldBe 0L
