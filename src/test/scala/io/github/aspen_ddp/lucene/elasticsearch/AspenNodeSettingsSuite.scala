package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.{DirectoryOptions, IndexConfig}
import org.elasticsearch.common.settings.Settings
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Path
import java.util.UUID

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
      "aspen.index.content_allocator", "aspen.index.chunk_size"))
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
