package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, DirectoryOptions}
import io.github.aspen_ddp.lucene.impl.LocalMirror
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.{aspenIndex, count, indexDocs, move, waitForSettled}
import org.apache.lucene.store.{Directory, FilterDirectory}
import org.elasticsearch.action.admin.cluster.reroute.{ClusterRerouteRequest, TransportClusterRerouteAction}
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.cluster.routing.allocation.command.CancelAllocationCommand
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
  * The first tests serve first (the default); those named "serve-first off" set `aspen.mirror.serve_first: false` on
  * the hot nodes
  *
  * Downloads are held with `LocalMirror.beforeAnyFile`, for the files of the test's own index only (other suites'
  * mirrors share the JVM). The hook is JVM-global, and this suite resets it to a no-op after each use: no other suite
  * may set it, or the two would replace each other's hooks. The hook runs on the directories' `ExecutionContext`,
  * which here is the suite's serial one, the in-memory Aspen system's own: blocking it would stall Aspen. So a held
  * download fails instead, and the mirror retries it after its back-off once the hold is lifted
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
  private def tierSettings(roleTier: Int => String, hot: Settings)(i: Int): Settings =
    val b = Settings.builder().putList("node.roles", roles(roleTier(i)).asJava)
    if i == 1 then b.put(AspenNodeSettings.NodeTier.getKey, "hot")
    if Hot.contains(i) then b.put(hot)
    b.build()

  private def place(i: Int): String = if Hot.contains(i) then "hot" else "warm"

  private def withTiers[T](roleTier: Int => String = place,
                           plugins: Seq[Class[? <: org.elasticsearch.plugins.Plugin]] = Seq.empty,
                           settings: Settings = Settings.EMPTY, hot: Settings = Settings.EMPTY)
                          (body: TestCluster => T) =
    // Node 1 is hot by its setting over warm roles, wherever `roleTier` puts it; nodes 0 and 1 also get `hot`
    withAspenCluster(3, hotOptions, nodeSettings = tierSettings(i => if i == 1 then "warm" else roleTier(i), hot),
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

  atest("closing and reopening an index on a hot node keeps its mirror: nothing downloads again"):
    withTiers(): cluster =>
      create(cluster, "closing", "hot")
      val node = cluster.nodeOf("closing", 0)
      // Pinned, so that the closed and the reopened shard come back to the same node
      cluster.client().admin().indices().prepareUpdateSettings("closing")
        .setSettings(Settings.builder().put("index.routing.allocation.include._name", cluster.nodeName(node))).get()
      waitForSettled(cluster, "closing")
      directory(cluster, node, "closing").waitUntilLocal(60.seconds) shouldBe true
      val folder = mirrorFolder(cluster, node, "closing")

      def check(state: String): Unit =
        waitForSettled(cluster, "closing")
        withClue(s"$state: "):
          cluster.nodeOf("closing", 0) shouldBe node
          val dir = directory(cluster, node, "closing")
          dir.options.mirror.map(_.path) shouldBe Some(os.Path(folder))
          dir.waitUntilLocal(60.seconds) shouldBe true
          dir.localMirror.get.downloadsStarted shouldBe 0L
          isEmptyOrAbsent(trashFolder(cluster, node)) shouldBe true

      cluster.client(cluster.master).admin().indices().prepareClose("closing").get().isAcknowledged shouldBe true
      check("closed")
      cluster.client(cluster.master).admin().indices().prepareOpen("closing").get().isAcknowledged shouldBe true
      check("reopened")
      count(cluster, "closing") shouldBe Docs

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

  /** Hot node settings with serve-first off, waiting at most `wait` */
  private def serveFirstOff(wait: FiniteDuration = 20.minutes): Settings =
    Settings.builder()
      .put(AspenNodeSettings.MirrorServeFirst.getKey, false)
      .put(AspenNodeSettings.MirrorWaitTimeout.getKey, s"${wait.toMillis}ms")
      .build()

  /** Whether `messages` hold the warning that `index`'s shard serves before it is local, for `reason` */
  private def servedWarning(messages: Seq[String], index: String, reason: String): Boolean =
    val pattern = s"(?s).*\\[$index\\]\\[0\\].*serves before it is local.*$reason.*bytes.*".r
    messages.exists(pattern.matches)

  /** `index`'s primary routing entry, as the master sees it */
  private def primaryRouting(cluster: TestCluster, index: String) =
    cluster.state(cluster.master).routingTable(ProjectId.DEFAULT).index(index).shard(0).primaryShard

  /** Sets `index`'s placement to the `tier` nodes, without waiting */
  private def place(cluster: TestCluster, index: String, tier: String): Unit =
    cluster.client().admin().indices().prepareUpdateSettings(index)
      .setSettings(Settings.builder().put("index.routing.allocation.include._name", names(tier))).get()

  /** Sets `index`'s replica count */
  private def replicas(cluster: TestCluster, index: String, n: Int): Unit =
    cluster.client().admin().indices().prepareUpdateSettings(index)
      .setSettings(Settings.builder().put("index.number_of_replicas", n)).get()

  /** Waits up to `timeout` until `index` has no relocating or initializing shard, then until it has settled: held
    * downloads are retried after a back-off that grows with each failure, past `waitForSettled`'s own timeout
    */
  private def settle(cluster: TestCluster, index: String, timeout: FiniteDuration = 120.seconds): Unit =
    eventually(timeout, s"$index settling"):
      AspenClusterOps.shardsOf(cluster, index).forall(_.started)
    waitForSettled(cluster, index)

  /** Starts the relocation of `index`'s shard from the warm node to a hot one with every download of its files held,
    * and waits until a download reaches the hold; the relocation's id
    */
  private def startHeldMove(cluster: TestCluster, index: String, hold: DownloadHold): String =
    place(cluster, index, "hot")
    eventually(30.seconds, s"$index relocating to a hot node")(primaryRouting(cluster, index).relocating())
    eventually(30.seconds, "a download of the moved shard reaching the hold")(hold.held.get > 0)
    primaryRouting(cluster, index).allocationId.getRelocationId

  atest("serve-first off: a relocation to a hot node hands off only once the copy is local"):
    withTiers(hot = serveFirstOff()): cluster =>
      create(cluster, "moving", "warm")
      val ids = fileIds(cluster, Warm, "moving")
      holdingDownloads(ids): hold =>
        val relocation = startHeldMove(cluster, "moving", hold)
        // Still relocating, to the same target, and searchable on its source, while the download is held
        val until = 4.seconds.fromNow
        while until.hasTimeLeft() do
          val routing = primaryRouting(cluster, "moving")
          withClue(s"$routing: "):
            routing.relocating() shouldBe true
            routing.currentNodeId shouldBe cluster.nodeId(Warm)
            routing.allocationId.getRelocationId shouldBe relocation
          Thread.sleep(100)
        count(cluster, "moving") shouldBe Docs
        hold.release()
        // The held downloads are retried after their back-off, then the hand-off completes: to the same target, so its
        // recovery never failed
        settle(cluster, "moving")
        val hot = cluster.nodeOf("moving", 0)
        Hot should contain(hot)
        primaryRouting(cluster, "moving").allocationId.getId shouldBe relocation
        directory(cluster, hot, "moving").waitUntilLocal(1.second) shouldBe true
        count(cluster, "moving") shouldBe Docs

  atest("serve-first off: a primary relocation's wait happens before the source swaps"):
    // The source keeps its writer, and the index takes writes, throughout the target's wait
    withTiers(hot = serveFirstOff()): cluster =>
      create(cluster, "writable", "warm")
      val ids = fileIds(cluster, Warm, "writable")
      holdingDownloads(ids): hold =>
        startHeldMove(cluster, "writable", hold)
        AspenClusterOps.indexing(cluster, "writable", cluster.master): indexer =>
          indexer.await(20)
          primaryRouting(cluster, "writable").relocating() shouldBe true
          AspenClusterOps.shardOn(cluster, Warm, "writable")
            .withEngine[Boolean](_.isInstanceOf[AspenPrimaryEngine]) shouldBe true
          hold.release()
          settle(cluster, "writable")
          indexer.await(5)
          indexer.verify(others = Docs)
        Hot should contain(cluster.nodeOf("writable", 0))

  atest("serve-first off: a cancelled relocation ends its wait"):
    withTiers(hot = serveFirstOff()): cluster =>
      create(cluster, "cancelled", "warm")
      val ids = fileIds(cluster, Warm, "cancelled")
      holdingDownloads(ids): hold =>
        startHeldMove(cluster, "cancelled", hold)
        val target = cluster.state(cluster.master).nodes.get(primaryRouting(cluster, "cancelled").relocatingNodeId)
        val hot = Hot.find(i => cluster.nodeId(i) == target.getId).get
        val folder = mirrorFolder(cluster, hot, "cancelled")
        AspenMirrors.inUse(folder) shouldBe true
        // Placed back on the warm node, and the relocation cancelled (Elasticsearch does not cancel a relocation whose
        // target a filter no longer allows): the target shard is removed, and its recovery cancelled
        place(cluster, "cancelled", "warm")
        val timeout = TestCluster.timeValue(TestCluster.Timeout)
        cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE,
          new ClusterRerouteRequest(timeout, timeout).add(new CancelAllocationCommand("cancelled", 0,
            cluster.nodeName(hot), false, ProjectId.DEFAULT))).get()
        // The wait ends with its recovery, which releases the store: its directory closes, its mirror no longer in use
        eventually(30.seconds, "the target shard removed, its wait ended and its directory closed"):
          !primaryRouting(cluster, "cancelled").relocating() && !AspenMirrors.inUse(folder)
        cluster.nodeOf("cancelled", 0) shouldBe Warm
        AspenClusterOps.shardOn(cluster, Warm, "cancelled")
          .withEngine[Boolean](_.isInstanceOf[AspenPrimaryEngine]) shouldBe true
        indexDocs(cluster, "cancelled", Docs until Docs + 10)
        count(cluster, "cancelled") shouldBe Docs + 10

  atest("serve-first off: at the time limit the copy serves anyway, with a warning"):
    withTiers(hot = serveFirstOff(2.seconds)): cluster =>
      create(cluster, "limited", "hot")
      val primary = cluster.nodeOf("limited", 0)
      directory(cluster, primary, "limited").waitUntilLocal(60.seconds) shouldBe true
      val ids = fileIds(cluster, primary, "limited")
      LogCapture(classOf[AspenServeFirstWait]): messages =>
        holdingDownloads(ids): hold =>
          // A new replica, on the other hot node
          replicas(cluster, "limited", 1)
          cluster.waitForGreen("limited", 30.seconds)
          hold.held.get should be > 0
          val replica = Hot.find(_ != primary).get
          directory(cluster, replica, "limited").waitUntilLocal(200.millis) shouldBe false
          count(cluster, "limited") shouldBe Docs
          withClue(messages()):
            servedWarning(messages(), "limited", "time limit") shouldBe true

  atest("serve-first off: the wait follows a dynamic update of the recovery activity timeout"):
    withTiers(hot = serveFirstOff()): cluster =>
      create(cluster, "capped", "hot")
      val primary = cluster.nodeOf("capped", 0)
      directory(cluster, primary, "capped").waitUntilLocal(60.seconds) shouldBe true
      val ids = fileIds(cluster, primary, "capped")
      // A minute and two seconds: the wait is capped at two seconds, not the 20 minutes of the node settings
      cluster.client().admin().cluster().prepareUpdateSettings(TestCluster.timeValue(TestCluster.Timeout),
          TestCluster.timeValue(TestCluster.Timeout))
        .setPersistentSettings(Settings.builder().put("indices.recovery.recovery_activity_timeout", "62s")).get()
      LogCapture(classOf[AspenServeFirstWait]): messages =>
        holdingDownloads(ids): hold =>
          replicas(cluster, "capped", 1)
          cluster.waitForGreen("capped", 30.seconds)
          hold.held.get should be > 0
          count(cluster, "capped") shouldBe Docs
          withClue(messages()):
            servedWarning(messages(), "capped", "time limit") shouldBe true

  /** Writes through node `node` until a write is acknowledged, each attempt bounded, for at most `within` */
  private def writeOnce(cluster: TestCluster, node: Int, index: String, within: FiniteDuration): Unit =
    val deadline = within.fromNow
    var written = false
    while !written do
      written =
        try
          cluster.client(node).prepareIndex(index).setId("after").setSource(Map[String, Any]("n" -> -1).asJava)
            .setTimeout(TimeValue.timeValueSeconds(5)).execute().actionGet(10, java.util.concurrent.TimeUnit.SECONDS)
          true
        catch
          case _: Exception if deadline.hasTimeLeft() =>
            Thread.sleep(100)
            false

  /** Creates `index` with its primary on `primary` only, and `Docs` documents in a flushed commit */
  private def createOn(cluster: TestCluster, index: String, primary: Int): Unit =
    AspenClusterOps.create(cluster, index, aspenIndex(1, "index.number_of_replicas" -> "0",
      "index.routing.allocation.require._name" -> cluster.nodeName(primary)))
    indexDocs(cluster, index, 0 until Docs)
    cluster.client().admin().indices().prepareFlush(index).setForce(true).setWaitIfOngoing(true).get()

  /** Lets `index` have a replica on either hot node */
  private def addHotReplica(cluster: TestCluster, index: String): Unit =
    cluster.client().admin().indices().prepareUpdateSettings(index).setSettings(Settings.builder()
      .putNull("index.routing.allocation.require._name").put("index.routing.allocation.include._name", HotNames)
      .put("index.number_of_replicas", 1)).get()

  /** After the primary's node is lost the search replica is unassigned with it and, the primary now on the only other
    * hot node, cannot be placed: without replicas, searches go to the primary
    */
  private def dropReplicas(cluster: TestCluster, index: String, manager: Int): Unit =
    cluster.client(manager).admin().indices().prepareUpdateSettings(index)
      .setSettings(Settings.builder().put("index.number_of_replicas", 0)).get()
    cluster.waitForGreen(index, 30.seconds)
    cluster.client(manager).admin().indices().prepareRefresh(index).get()

  atest("serve-first off never delays a lost primary's placement on a hot node"):
    // Elasticsearch never promotes a search replica: a lost primary is placed again, here on the replica's hot node, as
    // a recovery from its store, which never waits. The replica served at its 1 s limit, its downloads still held
    withTiers(hot = serveFirstOff(1.second)): cluster =>
      // The primary on a hot node that is not the master, so the cluster keeps one through the crash
      val primary = Hot.find(_ != cluster.master).get
      val replica = Hot.find(_ != primary).get
      createOn(cluster, "promoted", primary)
      directory(cluster, primary, "promoted").waitUntilLocal(60.seconds) shouldBe true
      val ids = fileIds(cluster, primary, "promoted")
      holdingDownloads(ids): hold =>
        addHotReplica(cluster, "promoted")
        cluster.waitForGreen("promoted", 30.seconds)
        directory(cluster, replica, "promoted").waitUntilLocal(200.millis) shouldBe false
        val crashed = System.nanoTime()
        cluster.crashNode(primary)
        val manager = cluster.master
        writeOnce(cluster, manager, "promoted", 15.seconds)
        val took = (System.nanoTime() - crashed).nanos
        info(s"placed again and written ${took.toMillis} ms after the crash began")
        took should be < 20.seconds
        cluster.nodeOf("promoted", 0) shouldBe replica
        hold.held.get should be > 0
        directory(cluster, replica, "promoted").waitUntilLocal(200.millis) shouldBe false
        dropReplicas(cluster, "promoted", manager)
        count(cluster, "promoted") shouldBe Docs + 1

  atest("serve-first off: a primary placed while the newest commit's download is held keeps every acknowledged write"):
    // The replica is local and started; then the primary flushes a new commit whose download to the replica's node is
    // held, and the primary's node crashes. The primary placed on the replica's node must start from that newest
    // commit, not the older one its mirror shows: its writer opens the newest, and its sequence numbers must agree
    // (lucene-aspen shows the newest commit once the write lock is taken)
    withTiers(hot = serveFirstOff()): cluster =>
      val primary = Hot.find(_ != cluster.master).get
      val replica = Hot.find(_ != primary).get
      createOn(cluster, "promoted", primary)
      directory(cluster, primary, "promoted").waitUntilLocal(60.seconds) shouldBe true
      addHotReplica(cluster, "promoted")
      cluster.waitForGreen("promoted", 30.seconds)
      directory(cluster, replica, "promoted").waitUntilLocal(60.seconds) shouldBe true
      val before = fileIds(cluster, primary, "promoted")
      // The new commit's files are not known before it is written, so the replica's own mirror holds every new file
      // (this test's index only); once they are known, the JVM-wide hold takes over for them, so that the primary
      // placed on the replica's node, a new mirror, finds them held too
      val replicaMirror = directory(cluster, replica, "promoted").localMirror.get
      val replicaHeld = new AtomicInteger
      replicaMirror.beforeFile = id =>
        if !before.contains(id) then
          replicaHeld.incrementAndGet()
          throw new IOException(s"test: the download of $id is held")
      try
        // No refresh to wait for: with serve-first off the replica shows no point whose files are held
        val bulk = cluster.client().prepareBulk()
        for i <- Docs until Docs + 50 do
          bulk.add(new IndexRequest("promoted").id(i.toString).source(Map[String, Any]("n" -> i).asJava))
        val response = bulk.get()
        withClue(response.buildFailureMessage()):
          response.hasFailures shouldBe false
        cluster.client().admin().indices().prepareFlush("promoted").setForce(true).setWaitIfOngoing(true).get()
        eventually(30.seconds, "a download of the new commit reaching the hold")(replicaHeld.get > 0)
        val added = fileIds(cluster, primary, "promoted") -- before
        added should not be empty
        holdingDownloads(added): hold =>
          cluster.crashNode(primary)
          val manager = cluster.master
          writeOnce(cluster, manager, "promoted", 30.seconds)
          cluster.nodeOf("promoted", 0) shouldBe replica
          dropReplicas(cluster, "promoted", manager)
          // Every acknowledged document is searchable
          val hits = cluster.client(manager).prepareSearch("promoted").setSize(2 * Docs).setTrackTotalHits(true)
            .get().getHits
          val expected = (0 until Docs + 50).map(_.toString).toSet + "after"
          hits.getHits.map(_.getId).toSet shouldBe expected
          hits.getTotalHits.value() shouldBe expected.size
      finally replicaMirror.beforeFile = _ => ()

  atest("serve-first off: a hot replica whose downloads the free-space floor holds keeps showing new writes"):
    // The floor is the high disk watermark: an absolute one larger than any disk holds every download back. The flood
    // stage stays at one byte, so no index is made read-only
    def thresholds(enabled: Boolean): Settings =
      Settings.builder()
        .put("cluster.routing.allocation.disk.threshold_enabled", enabled)
        .put("cluster.routing.allocation.disk.watermark.low", "1000tb")
        .put("cluster.routing.allocation.disk.watermark.high", "1000tb")
        .put("cluster.routing.allocation.disk.watermark.flood_stage", "1b")
        .put("cluster.routing.allocation.disk.watermark.flood_stage.frozen", "1b")
        .build()
    withTiers(hot = serveFirstOff()): cluster =>
      def updateThresholds(enabled: Boolean): Unit =
        cluster.client().admin().cluster().prepareUpdateSettings(TestCluster.timeValue(TestCluster.Timeout),
          TestCluster.timeValue(TestCluster.Timeout)).setPersistentSettings(thresholds(enabled)).get()
      create(cluster, "floored", "hot")
      val primary = cluster.nodeOf("floored", 0)
      val replica = Hot.find(_ != primary).get
      replicas(cluster, "floored", 1)
      cluster.waitForGreen("floored", 30.seconds)
      val replicaDir = directory(cluster, replica, "floored")
      replicaDir.waitUntilLocal(60.seconds) shouldBe true
      updateThresholds(true)

      def countOnReplica: Long =
        cluster.client().prepareSearch("floored").setSize(0).setTrackTotalHits(true)
          .setPreference(s"_only_nodes:${cluster.nodeId(replica)}").get().getHits.getTotalHits.value()
      def write(from: Int, until: Int, flush: Boolean): Unit =
        val bulk = cluster.client().prepareBulk()
        for i <- from until until do
          bulk.add(new IndexRequest("floored").id(i.toString).source(Map[String, Any]("n" -> i).asJava))
        val response = bulk.get()
        withClue(response.buildFailureMessage()):
          response.hasFailures shouldBe false
        if flush then
          cluster.client().admin().indices().prepareFlush("floored").setForce(true).setWaitIfOngoing(true).get()
      def shows(expected: Long): Unit =
        eventually(30.seconds, s"the replica showing $expected documents"):
          cluster.client().admin().indices().prepareRefresh("floored").get()
          countOnReplica == expected

      // An NRT point, then a commit: each is shown at a refresh, read remotely while the floor holds its download
      write(Docs, Docs + 50, flush = false)
      shows(Docs + 50)
      write(Docs + 50, Docs + 100, flush = true)
      shows(Docs + 100)
      eventually(30.seconds, "the floor holding the replica's downloads")(replicaDir.localMirror.get.heldByFloor)
      replicaDir.waitUntilLocal(200.millis) shouldBe false
      // Once the floor is lifted the copy becomes local on its own: the mirror retries the held download after its
      // back-off. Nothing here lists, refreshes or waits on the replica's directory meanwhile (with no new write,
      // nothing else does either), so only the mirror's own retry can make it local
      updateThresholds(false)
      val mirror = replicaDir.localMirror.get
      eventually(90.seconds, "the replica's copy becoming local on its own"):
        mirror.shown.exists(_.files.values.forall(mirror.store.isLocal))
      // The hold clears as the retried target ends, which may come just after its files are local
      eventually(30.seconds, "the floor's hold cleared")(!mirror.heldByFloor)
      replicaDir.waitUntilLocal(1.second) shouldBe true
      countOnReplica shouldBe Docs + 100
