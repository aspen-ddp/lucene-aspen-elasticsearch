package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.IndexConfig
import org.elasticsearch.common.settings.{Setting, Settings}
import org.elasticsearch.common.unit.{ByteSizeUnit, ByteSizeValue}

import java.nio.file.Path
import java.util.UUID
import scala.util.Try

/** The node settings of the store: the node's Aspen client, and where new shard indexes are created. Every node that
  * may host Aspen shards, or be elected master, needs the same values. See "One Aspen client per node" in
  * docs/superpowers/specs/2026-12-18-store-design.md
  */
object AspenNodeSettings:
  /** Path of an Aspen client config file, as Aspen's command-line client takes, under the node's config directory:
    * relative paths resolve against it, and a path outside it fails node startup (`clientConfigPath`). Empty: the
    * node has no Aspen client and fails any Aspen shard placed on it
    */
  val ClientConfig: Setting[String] = Setting.simpleString("aspen.client.config", Setting.Property.NodeScope)

  /** The allocator of new shard indexes' metadata objects, as `pool:<uuid>` or `group:<uuid>` */
  val MetadataAllocator: Setting[String] =
    Setting.simpleString("aspen.index.metadata_allocator", Setting.Property.NodeScope)

  /** The allocator of new shard indexes' file contents, as `pool:<uuid>` or `group:<uuid>` */
  val ContentAllocator: Setting[String] =
    Setting.simpleString("aspen.index.content_allocator", Setting.Property.NodeScope)

  /** The chunk size of new shard indexes, 8mb (`IndexConfig`'s default) unless set; lucene-aspen caps it at the
    * content allocator's object size limit
    */
  val ChunkSize: Setting[ByteSizeValue] = Setting.byteSizeSetting("aspen.index.chunk_size",
    ByteSizeValue.of(8, ByteSizeUnit.MB), ByteSizeValue.ofBytes(1), ByteSizeValue.ofBytes(Int.MaxValue.toLong),
    Setting.Property.NodeScope)

  def all: Seq[Setting[?]] = Seq(ClientConfig, MetadataAllocator, ContentAllocator, ChunkSize)

  /** Parses `pool:<uuid>` or `group:<uuid>`; anything else is an `IllegalArgumentException` naming `key` */
  def parseAllocator(key: String, value: String): ObjectAllocatorId =
    def uuid(s: String): UUID = Try(UUID.fromString(s)).getOrElse(invalid)
    def invalid: Nothing =
      throw new IllegalArgumentException(s"$key must be pool:<uuid> or group:<uuid>, not \"$value\"")
    value match
      case s"pool:$id" => PoolObjectAllocatorId(PoolId(uuid(id)))
      case s"group:$id" => GroupObjectAllocatorId(AllocationGroupId(uuid(id)))
      case _ => invalid

  /** The absolute path of `aspen.client.config` in `settings`, resolved against `configDir`. Fails
    * `IllegalArgumentException` naming the setting if it is not under `configDir`, where the node's configuration
    * lives and which Elasticsearch lets plugins read
    */
  def clientConfigPath(settings: Settings, configDir: Path): Path =
    val dir = configDir.toAbsolutePath.normalize
    val value = ClientConfig.get(settings)
    val path = dir.resolve(value).normalize
    if !path.startsWith(dir) || path == dir then
      throw new IllegalArgumentException(s"${ClientConfig.getKey} must name a file under the node's config directory " +
        s"($dir), not \"$value\"")
    path

  /** The configuration of the shard indexes this node creates */
  def indexConfig(settings: Settings): IndexConfig =
    IndexConfig(parseAllocator(MetadataAllocator.getKey, MetadataAllocator.get(settings)),
      parseAllocator(ContentAllocator.getKey, ContentAllocator.get(settings)),
      ChunkSize.get(settings).getBytes.toInt)
