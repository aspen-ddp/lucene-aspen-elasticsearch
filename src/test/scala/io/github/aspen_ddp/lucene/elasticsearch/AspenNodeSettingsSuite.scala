package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.{BlockCache, DirectoryOptions, IndexConfig, PrewarmOptions}
import org.elasticsearch.common.settings.Settings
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
      "aspen.prewarm.max_bytes", "aspen.prewarm.timeout"))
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

  test("cacheSettingsSet names the cache and warming settings a node sets, in order"):
    assert(AspenNodeSettings.cacheSettingsSet(Settings.EMPTY).isEmpty)
    val s = Settings.builder().put("aspen.prewarm.timeout", "1s").put("aspen.cache.memory_size", "8mb")
      .put("aspen.index.chunk_size", "1mb").build()
    assert(AspenNodeSettings.cacheSettingsSet(s) == Seq("aspen.cache.memory_size", "aspen.prewarm.timeout"))
