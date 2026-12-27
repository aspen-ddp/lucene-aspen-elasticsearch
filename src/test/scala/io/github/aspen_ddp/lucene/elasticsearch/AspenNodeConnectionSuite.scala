package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{BlockCache, IndexConfig, PrewarmOptions}
import org.elasticsearch.common.settings.{ClusterSettings, Settings}
import org.elasticsearch.core.IOUtils
import org.elasticsearch.env.{Environment, NodeEnvironment, TestEnvironment}

import java.io.IOException
import java.nio.file.{Files, Path}
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.duration.*
import scala.util.Try

/** The plugin's connection to Aspen: an unreachable Aspen system does not stop the node, only its Aspen shards */
class AspenNodeConnectionSuite extends AspenElasticsearchSuite:
  /** A plugin whose connection attempts fail while `failing` is set, and otherwise use the test system's client */
  private class TestPlugin(failing: AtomicBoolean, attempts: AtomicInteger,
                           gate: CountDownLatch = CountDownLatch(0),
                           retryFloor: FiniteDuration = 300.millis) extends AspenPlugin:
    override protected def aspenRetryFloor: FiniteDuration = retryFloor
    override protected def aspenConnectWait: FiniteDuration = 10.seconds

    override protected def newAspenNode(settings: Settings, environment: Environment,
                                        nodeId: String): Option[AspenNode] =
      attempts.incrementAndGet()
      gate.await()
      if failing.get then
        throw new java.net.ConnectException("injected: Aspen is unreachable")
      Some(new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096),
        nodeDirectoryOptions(nodeId), mirror = nodeMirrorOptions)(using executionContext))

  private def allocator: String = s"pool:${radicle.poolId.uuid}"

  /** Runs `body` with a plugin started (`startAspen`) with `settings` on a fresh node environment */
  private def withPlugin[T](plugin: AspenPlugin, settings: Settings.Builder = configured)
                           (body: (AspenPlugin, String) => T): T =
    withPluginOn(plugin, settings)((p, nodeEnv) => body(p, nodeEnv.nodeId))

  /** As `withPlugin`, giving `body` the node environment */
  private def withPluginOn[T](plugin: AspenPlugin, settings: Settings.Builder)
                             (body: (AspenPlugin, NodeEnvironment) => T): T =
    val home = Files.createTempDirectory("aspen-node-home")
    val s = settings.put(Environment.PATH_HOME_SETTING.getKey, home.toString).build()
    val env = TestEnvironment.newEnvironment(s)
    val nodeEnv = new NodeEnvironment(s, env)
    try
      plugin.startAspen(env, nodeEnv, new ClusterSettings(s, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))
      body(plugin, nodeEnv)
    finally
      Try(plugin.close())
      Try(nodeEnv.close())
      IOUtils.rm(home)

  private def configured: Settings.Builder = Settings.builder()
    .put(AspenNodeSettings.ClientConfig.getKey, "aspen-client.yaml")
    .put(AspenNodeSettings.MetadataAllocator.getKey, allocator)
    .put(AspenNodeSettings.ContentAllocator.getKey, allocator)

  atest("startAspen finishes while Aspen is unreachable, and the node fails naming the reachability"):
    blockingly:
      withPlugin(TestPlugin(AtomicBoolean(true), AtomicInteger())): (plugin, _) =>
        val e = intercept[IOException](plugin.aspenNode())
        e.getMessage should include("cannot reach the Aspen system")
        e.getMessage should include("aspen.client.config")
        e.getMessage should include("injected: Aspen is unreachable")

  atest("startAspen does not wait for the connection attempt"):
    val gate = CountDownLatch(1)
    blockingly:
      withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger(), gate)): (plugin, nodeId) =>
        // startAspen returned while the attempt is still blocked; a caller then waits for it
        gate.getCount shouldBe 1
        gate.countDown()
        plugin.aspenNode().map(_.options.holder) shouldBe Some(nodeId)

  atest("a caller waits at most its own bound for an attempt that does not complete"):
    val gate = CountDownLatch(1)
    blockingly:
      try
        withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger(), gate)): (plugin, _) =>
          val start = System.nanoTime()
          val e = intercept[IOException](plugin.aspenNode(2.seconds))
          val took = (System.nanoTime() - start).nanos
          e.getMessage should include("no connection within 2 seconds")
          took should be >= 2.seconds
          took should be < 5.seconds
      finally gate.countDown()

  atest("a client config file outside the node's config directory fails startAspen"):
    blockingly:
      val e = intercept[IllegalArgumentException]:
        withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger()),
          configured.put(AspenNodeSettings.ClientConfig.getKey, "/etc/aspen-client.yaml"))((_, _) => ())
      e.getMessage should include(AspenNodeSettings.ClientConfig.getKey)
      e.getMessage should include("config directory")

  atest("a connection closed before its first attempt never attempts one"):
    val attempts = AtomicInteger()
    blockingly:
      val connection = AspenNodeConnection(() => { attempts.incrementAndGet(); throw new IOException("unused") },
        retryFloor = 0.millis)(using executionContext)
      connection.close()
      intercept[IOException](connection.node(100.millis)).getMessage should include("closed")
      attempts.get shouldBe 0

  atest("a failed attempt is not retried before the retry floor"):
    val failing = AtomicBoolean(true)
    val attempts = AtomicInteger()
    blockingly:
      withPlugin(TestPlugin(failing, attempts)): (plugin, _) =>
        intercept[IOException](plugin.aspenNode())
        failing.set(false)
        intercept[IOException](plugin.aspenNode())
        attempts.get shouldBe 1

  atest("once Aspen is reachable, a caller after the retry floor gets the node"):
    val failing = AtomicBoolean(true)
    val attempts = AtomicInteger()
    blockingly:
      withPlugin(TestPlugin(failing, attempts)): (plugin, nodeId) =>
        intercept[IOException](plugin.aspenNode())
        failing.set(false)
        Thread.sleep(400)
        plugin.aspenNode().map(_.options.holder) shouldBe Some(nodeId)
        attempts.get shouldBe 2

  atest("a malformed allocator still fails startAspen"):
    blockingly:
      val e = intercept[IllegalArgumentException]:
        withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger()),
          configured.put(AspenNodeSettings.ContentAllocator.getKey, "nope"))((_, _) => ())
      e.getMessage should include(AspenNodeSettings.ContentAllocator.getKey)

  atest("a configured client without allocators fails startAspen, naming the setting"):
    blockingly:
      val e = intercept[IllegalArgumentException]:
        withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger()),
          Settings.builder().put(AspenNodeSettings.ClientConfig.getKey, "aspen-client.yaml"))((_, _) => ())
      e.getMessage should include(AspenNodeSettings.MetadataAllocator.getKey)

  atest("a node without aspen.client.config has no Aspen node and never attempts a connection"):
    val attempts = AtomicInteger()
    blockingly:
      withPlugin(TestPlugin(AtomicBoolean(false), attempts), Settings.builder()): (plugin, _) =>
        plugin.aspenNode() shouldBe None
        attempts.get shouldBe 0

  /** What `startAspen` logs, which it does on its caller's thread: other suites' nodes log to the same logger */
  private def startCapture[T](body: (() => Seq[String]) => T): T =
    LogCapture(classOf[AspenPlugin], onlyThisThread = true)(body)

  private def tier(nodeEnv: NodeEnvironment): Path = nodeEnv.nodeDataPaths()(0).resolve(AspenNodeCache.DiskFolder)

  atest("with cache settings, the node's directories carry one cache, the same across connection retries"):
    val failing = AtomicBoolean(true)
    val attempts = AtomicInteger()
    blockingly:
      withPluginOn(TestPlugin(failing, attempts),
        configured.put("aspen.cache.memory_size", "8mb").put("aspen.cache.disk_size", "8mb")): (plugin, nodeEnv) =>
        intercept[IOException](plugin.aspenNode())
        failing.set(false)
        Thread.sleep(400)
        val cache = plugin.aspenNode().get.options.blockCache
        attempts.get shouldBe 2
        (cache ne BlockCache.shared) shouldBe true
        cache.memoryStats.capacity shouldBe 8L * 1024 * 1024
        Files.isDirectory(tier(nodeEnv)) shouldBe true

  atest("without cache settings, directories use the shared cache and lucene-aspen's warming limits"):
    blockingly:
      withPluginOn(TestPlugin(AtomicBoolean(false), AtomicInteger()), configured): (plugin, nodeEnv) =>
        val options = plugin.aspenNode().get.options
        (options.blockCache eq BlockCache.shared) shouldBe true
        options.prewarm shouldBe PrewarmOptions()
        Files.exists(tier(nodeEnv)) shouldBe false

  atest("the prewarm settings reach the directories"):
    blockingly:
      withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger()),
        configured.put("aspen.prewarm.max_bytes", "0b")): (plugin, _) =>
        val options = plugin.aspenNode().get.options
        options.prewarm.enabled shouldBe false
        (options.blockCache eq BlockCache.shared) shouldBe true

  atest("cache settings on a node without an Aspen client are ignored with a warning"):
    blockingly:
      startCapture: logged =>
        withPluginOn(TestPlugin(AtomicBoolean(false), AtomicInteger()),
          Settings.builder().put("aspen.cache.memory_size", "8mb").put("aspen.cache.disk_size", "8mb")):
          (plugin, nodeEnv) =>
            plugin.aspenNode() shouldBe None
            Files.exists(tier(nodeEnv)) shouldBe false
        val warnings = logged().filter(_.contains("aspen.cache.memory_size"))
        warnings.size shouldBe 1
        warnings.head should include("aspen.cache.disk_size")

  atest("a node without an Aspen client warns about tier settings it sets, not derived ones"):
    blockingly:
      def warnings(builder: Settings.Builder) =
        startCapture: logged =>
          withPluginOn(TestPlugin(AtomicBoolean(false), AtomicInteger()), builder)((_, _) => ())
          logged().filter(_.contains("aspen.node.tier"))
      warnings(Settings.builder().putList("node.roles", "master", "data_hot")) shouldBe empty
      val set = warnings(Settings.builder().putList("node.roles", "master", "data_hot")
        .put("aspen.node.tier", "hot").put("aspen.mirror.serve_first", "false"))
      set.size shouldBe 1
      set.head should include("aspen.mirror.serve_first")

  atest("a hot node's shards mirror under their shard folders, and its tier is logged with its source"):
    blockingly:
      def started(builder: Settings.Builder): (Option[AspenNode], Seq[String], Path) =
        startCapture: logged =>
          withPluginOn(TestPlugin(AtomicBoolean(false), AtomicInteger()), builder): (plugin, nodeEnv) =>
            (plugin.aspenNode(), logged().filter(_.contains("tier is hot")), nodeEnv.nodeDataPaths()(0))
      val (fromSetting, settingLog, root) = started(configured.put("aspen.node.tier", "hot"))
      val path = AspenMirrorsSuite.shardPath(root, "uuid", 0)
      fromSetting.flatMap(_.mirror).map(_(path).path) shouldBe Some(os.Path(path.getDataPath.resolve("aspen-mirror")))
      settingLog.size shouldBe 1
      settingLog.head should include("aspen.node.tier")
      val (fromRoles, rolesLog, _) = started(configured.putList("node.roles", "master", "data_hot"))
      fromRoles.flatMap(_.mirror) should not be empty
      rolesLog.size shouldBe 1
      rolesLog.head should include("roles")
      val (warm, warmLog, _) = started(configured)
      warm.flatMap(_.mirror) shouldBe None
      warmLog shouldBe empty

  atest("a node's start empties the mirror trash a crash left under its data paths"):
    blockingly:
      val home = Files.createTempDirectory("aspen-node-home")
      val s = configured.put(Environment.PATH_HOME_SETTING.getKey, home.toString).build()
      val env = TestEnvironment.newEnvironment(s)
      val nodeEnv = new NodeEnvironment(s, env)
      val plugin = TestPlugin(AtomicBoolean(false), AtomicInteger())
      try
        val trash = AspenMirrors.trash(nodeEnv.nodeDataPaths()(0))
        Files.write(Files.createDirectories(trash.resolve("crashed")).resolve("file-1"), Array.fill[Byte](16)(1))
        plugin.startAspen(env, nodeEnv, new ClusterSettings(s, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))
        val deadline = 10.seconds.fromNow
        def left = { val l = Files.list(trash); try l.count() finally l.close() }
        while left > 0 && deadline.hasTimeLeft() do Thread.sleep(50)
        left shouldBe 0L
      finally
        Try(plugin.close())
        Try(nodeEnv.close())
        IOUtils.rm(home)

  atest("close closes the node's own cache, freeing its disk tier"):
    blockingly:
      withPluginOn(TestPlugin(AtomicBoolean(false), AtomicInteger()),
        configured.put("aspen.cache.disk_size", "8mb")): (plugin, nodeEnv) =>
        plugin.aspenNode()
        plugin.close()
        val again = AspenNodeCache.build(Settings.builder().put("aspen.cache.disk_size", "8mb").build(),
          nodeEnv.nodeDataPaths()(0), true, 0L)
        again.foreach(_.close())
        again.isDefined shouldBe true
