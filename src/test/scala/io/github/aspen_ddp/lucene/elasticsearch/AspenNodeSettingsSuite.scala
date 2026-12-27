package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.{BlockCache, DirectoryOptions, IndexConfig, PrewarmOptions}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.TimeValue
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Path
import java.util.UUID
import scala.concurrent.duration.*

class AspenNodeSettingsSuite extends AnyFunSuite:
  EsLogging.ensure()
  private val uuid = UUID.randomUUID()

  test("parseAllocator reads pool:<uuid>"):
    assert(AspenNodeSettings.parseAllocator("k", s"pool:$uuid") == PoolObjectAllocatorId(PoolId(uuid)))

  test("parseAllocator reads group:<uuid>"):
    assert(AspenNodeSettings.parseAllocator("k", s"group:$uuid") == GroupObjectAllocatorId(AllocationGroupId(uuid)))

  test("parseAllocator refuses other values, naming the key"):
    for v <- Seq("nope", "pool:not-a-uuid", "", s"disk:$uuid") do
      val e = intercept[IllegalArgumentException](AspenNodeSettings.parseAllocator("k", v))
      assert(e.getMessage.contains("k"), v)

  test("the settings are node-scoped with their documented keys and defaults"):
    assert(AspenNodeSettings.all.forall(_.hasNodeScope))
    assert(AspenNodeSettings.all.map(_.getKey) == Seq("aspen.client.config", "aspen.index.metadata_allocator",
      "aspen.index.content_allocator", "aspen.index.chunk_size", "aspen.cache.memory_size", "aspen.cache.disk_size",
      "aspen.prewarm.max_bytes", "aspen.prewarm.timeout", "aspen.node.tier", "aspen.mirror.serve_first",
      "aspen.mirror.wait_timeout", "aspen.node.copies", "aspen.cluster_state.enabled",
      "aspen.cluster_state.heartbeat_frequency", "aspen.cluster_state.max_missed_heartbeats"))
    assert(!AspenNodeSettings.all.exists(_.isDynamic))
    assert(AspenNodeSettings.ClientConfig.get(Settings.EMPTY) == "")
    assert(AspenNodeSettings.ChunkSize.get(Settings.EMPTY).getBytes == IndexConfig.DefaultChunkSize)

  test("a chunk size below one byte is refused"):
    val s = Settings.builder().put("aspen.index.chunk_size", "0b").build()
    intercept[IllegalArgumentException](AspenNodeSettings.ChunkSize.get(s))

  test("indexConfig builds the shard indexes' configuration from the settings"):
    val s = Settings.builder()
      .put("aspen.index.metadata_allocator", s"pool:$uuid")
      .put("aspen.index.content_allocator", s"group:$uuid")
      .put("aspen.index.chunk_size", "1mb")
      .build()
    assert(AspenNodeSettings.indexConfig(s) ==
      IndexConfig(PoolObjectAllocatorId(PoolId(uuid)), GroupObjectAllocatorId(AllocationGroupId(uuid)), 1024 * 1024))

  test("indexConfig without allocators fails naming the setting"):
    val e = intercept[IllegalArgumentException](AspenNodeSettings.indexConfig(Settings.EMPTY))
    assert(e.getMessage.contains("aspen.index.metadata_allocator"))

  test("the plugin registers the node settings"):
    assert(AspenNodeSettings.all.forall(AspenPlugin().getSettings.contains))

  test("clientConfigPath resolves a relative path against the config directory"):
    val dir = Path.of("/srv/node/config")
    val s = Settings.builder().put(AspenNodeSettings.ClientConfig.getKey, "aspen/client.yaml").build()
    assert(AspenNodeSettings.clientConfigPath(s, dir) == dir.resolve("aspen/client.yaml"))
    val abs = Settings.builder().put(AspenNodeSettings.ClientConfig.getKey, "/srv/node/config/c.yaml").build()
    assert(AspenNodeSettings.clientConfigPath(abs, dir) == dir.resolve("c.yaml"))

  test("clientConfigPath refuses a path outside the config directory, naming the setting"):
    val dir = Path.of("/srv/node/config")
    for v <- Seq("/etc/aspen.yaml", "../aspen.yaml", "a/../../aspen.yaml", ".") do
      val s = Settings.builder().put(AspenNodeSettings.ClientConfig.getKey, v).build()
      val e = intercept[IllegalArgumentException](AspenNodeSettings.clientConfigPath(s, dir))
      assert(e.getMessage.contains("aspen.client.config"), v)

  test("directory options name the node and wait for write.lock until a crashed holder's lease could expire"):
    val defaults = DirectoryOptions()
    val o = AspenNode.directoryOptions("node-a")
    assert(o.holder == "node-a")
    assert(o.lockWait == defaults.leaseExpiry + defaults.leaseRenewInterval)

  test("the cache and prewarm settings default to lucene-aspen's values"):
    assert(AspenNodeSettings.CacheMemorySize.get(Settings.EMPTY).getBytes == BlockCache.DefaultMaxBytes)
    assert(AspenNodeSettings.CacheDiskSize.get(Settings.EMPTY).getBytes == 0L)
    assert(AspenNodeSettings.prewarmOptions(Settings.EMPTY) == PrewarmOptions())

  test("the cache memory size must be positive"):
    val s = Settings.builder().put("aspen.cache.memory_size", "0b").build()
    val e = intercept[IllegalArgumentException](AspenNodeSettings.CacheMemorySize.get(s))
    assert(e.getMessage.contains("aspen.cache.memory_size"))

  test("negative disk size and prewarm limits are refused"):
    for (key, value) <- Seq("aspen.cache.disk_size" -> "-1b", "aspen.prewarm.max_bytes" -> "-1b",
        "aspen.prewarm.timeout" -> "-1s") do
      val s = Settings.builder().put(key, value).build()
      intercept[IllegalArgumentException](AspenNodeSettings.prewarmOptions(s) ->
        AspenNodeSettings.CacheDiskSize.get(s))

  test("prewarmOptions reads the limits"):
    val s = Settings.builder().put("aspen.prewarm.max_bytes", "1mb").put("aspen.prewarm.timeout", "250ms").build()
    val o = AspenNodeSettings.prewarmOptions(s)
    assert(o.maxBytes == 1024L * 1024)
    assert(o.timeout == 250.millis)
    assert(o.extensions == PrewarmOptions().extensions)
    assert(o.enabled)
    val off = Settings.builder().put("aspen.prewarm.max_bytes", "0b").build()
    assert(!AspenNodeSettings.prewarmOptions(off).enabled)
    val noTime = Settings.builder().put("aspen.prewarm.timeout", "0s").build()
    assert(!AspenNodeSettings.prewarmOptions(noTime).enabled)

  test("clientOnlySettingsSet names the cache, warming and tier settings a node sets, in order"):
    assert(AspenNodeSettings.clientOnlySettingsSet(Settings.EMPTY).isEmpty)
    val s = Settings.builder().put("aspen.prewarm.timeout", "1s").put("aspen.cache.memory_size", "8mb")
      .put("aspen.index.chunk_size", "1mb").build()
    assert(AspenNodeSettings.clientOnlySettingsSet(s) == Seq("aspen.cache.memory_size", "aspen.prewarm.timeout"))

  test("the cluster state settings default to off, 15 s and 2"):
    assert(!AspenNodeSettings.ClusterStateEnabled.get(Settings.EMPTY))
    assert(AspenNodeSettings.HeartbeatFrequency.get(Settings.EMPTY) == TimeValue.timeValueSeconds(15))
    assert(AspenNodeSettings.MaxMissedHeartbeats.get(Settings.EMPTY) == 2)
    for (key, value) <- Seq("aspen.cluster_state.heartbeat_frequency" -> "999ms",
        "aspen.cluster_state.max_missed_heartbeats" -> "0") do
      val s = Settings.builder().put(key, value).build()
      val e = intercept[IllegalArgumentException](
        AspenNodeSettings.HeartbeatFrequency.get(s) -> AspenNodeSettings.MaxMissedHeartbeats.get(s))
      assert(e.getMessage.contains(key))

  private def copies(value: String): Settings = Settings.builder().put("aspen.node.copies", value).build()

  test("aspen.node.copies defaults to all and takes index or search"):
    val s = AspenNodeSettings.NodeCopies
    assert(s.getKey == "aspen.node.copies" && s.hasNodeScope && !s.isDynamic)
    assert(s.get(Settings.EMPTY) == "all")
    Seq("all", "index", "search").foreach(v => assert(s.get(copies(v)) == v))
    val e = intercept[IllegalArgumentException](s.get(copies("both")))
    assert(e.getMessage.contains("aspen.node.copies") && e.getMessage.contains("both"), e.getMessage)
    // A node without an Aspen client publishes it too, and placement honours it: not to be reported as ignored
    assert(AspenNodeSettings.clientOnlySettingsSet(copies("index")).isEmpty)

  test("a node publishes aspen.node.copies as an attribute only when it is not all"):
    assert(AspenNodeSettings.copiesAttribute(Settings.EMPTY).isEmpty)
    assert(AspenNodeSettings.copiesAttribute(copies("all")).isEmpty)
    assert(AspenNodeSettings.copiesAttribute(copies("index")) ==
      Settings.builder().put("node.attr.aspen_copies", "index").build())

  test("a node attribute aspen_copies set by hand is refused, naming aspen.node.copies"):
    val s = Settings.builder().put("node.attr.aspen_copies", "index").build()
    val e = intercept[IllegalArgumentException](AspenNodeSettings.copiesAttribute(s))
    assert(e.getMessage.contains("aspen.node.copies") && e.getMessage.contains("node.attr.aspen_copies"), e.getMessage)

  private def roles(rs: String*): Settings =
    Settings.builder().putList("node.roles", rs*).build()

  test("the tier comes from the node's roles"):
    val hot = Seq(Seq("data_hot"), Seq("data_hot", "data_content"), Seq("master", "data_hot", "data_content"))
    val warm = Seq(Seq("data_warm"), Seq("data_cold"), Seq("data_content"), Seq("data_hot", "data_warm"),
      Seq("data_hot", "data_frozen"), Seq("data"), Seq("master"))
    hot.foreach(r => assert(AspenNodeSettings.isHot(roles(r*)), r))
    warm.foreach(r => assert(!AspenNodeSettings.isHot(roles(r*)), r))
    assert(AspenNodeSettings.NodeTier.get(Settings.EMPTY) == "warm")
    assert(!AspenNodeSettings.isHot(Settings.EMPTY))

  test("aspen.node.tier overrides the roles"):
    def withTier(tier: String, rs: String*) =
      Settings.builder().put(roles(rs*)).put("aspen.node.tier", tier).build()
    assert(!AspenNodeSettings.isHot(withTier("warm", "data_hot")))
    assert(AspenNodeSettings.isHot(withTier("hot", "data_warm")))

  test("an invalid tier is refused"):
    val s = Settings.builder().put("aspen.node.tier", "cold").build()
    val e = intercept[IllegalArgumentException](AspenNodeSettings.NodeTier.get(s))
    assert(e.getMessage.contains("aspen.node.tier") && e.getMessage.contains("cold"), e.getMessage)

  test("the mirror settings default to serve first and 20 minutes"):
    val first = AspenNodeSettings.MirrorServeFirst
    val wait = AspenNodeSettings.MirrorWaitTimeout
    assert(first.getKey == "aspen.mirror.serve_first" && wait.getKey == "aspen.mirror.wait_timeout")
    assert(first.get(Settings.EMPTY).booleanValue)
    assert(wait.get(Settings.EMPTY) == TimeValue.timeValueMinutes(20))
    assert(first.hasNodeScope && wait.hasNodeScope && !first.isDynamic && !wait.isDynamic)

  test("effectiveWait stays a minute under the recovery activity timeout"):
    def m(n: Long) = TimeValue.timeValueMinutes(n)
    assert(AspenNodeSettings.effectiveWait(m(20), m(30)) == 20.minutes)
    assert(AspenNodeSettings.effectiveWait(m(20), m(10)) == 9.minutes)
    assert(AspenNodeSettings.effectiveWait(m(20), TimeValue.timeValueSeconds(30)) == 0.millis)
    assert(AspenNodeSettings.effectiveWait(TimeValue.ZERO, m(30)) == 0.millis)
