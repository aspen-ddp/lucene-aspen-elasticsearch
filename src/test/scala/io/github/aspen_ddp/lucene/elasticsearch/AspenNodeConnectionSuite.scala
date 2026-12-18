package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.IndexConfig
import org.elasticsearch.common.settings.Settings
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
        AspenNode.directoryOptions(nodeId))(using executionContext))

  private def allocator: String = s"pool:${radicle.poolId.uuid}"

  /** Runs `body` with a plugin started (`startAspen`) with `settings` on a fresh node environment */
  private def withPlugin[T](plugin: AspenPlugin, settings: Settings.Builder = configured)
                           (body: (AspenPlugin, String) => T): T =
    val home = Files.createTempDirectory("aspen-node-home")
    val s = settings.put(Environment.PATH_HOME_SETTING.getKey, home.toString).build()
    val env = TestEnvironment.newEnvironment(s)
    val nodeEnv = new NodeEnvironment(s, env)
    try
      plugin.startAspen(env, nodeEnv)
      body(plugin, nodeEnv.nodeId)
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
