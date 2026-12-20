package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.{BlockCache, IndexConfig, PrewarmOptions}
import org.elasticsearch.common.settings.{Setting, Settings}
import org.elasticsearch.common.unit.{ByteSizeUnit, ByteSizeValue}
import org.elasticsearch.core.TimeValue

import java.nio.file.Path
import java.util.UUID
import scala.concurrent.duration.*
import scala.util.Try

/** The node settings of the store: the node's Aspen client, where new shard indexes are created, and the node's block
  * cache and warming limits. Every node that may host Aspen shards, or be elected master, needs the same client and
  * index values. See "One Aspen client per node" in docs/superpowers/specs/2026-12-18-store-design.md, and
  * docs/Design.md, "Caches and warming"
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

  /** The off-heap memory of the node's block cache (`BlockCache` `maxBytes`), 256mb (`BlockCache.DefaultMaxBytes`)
    * unless set; must be positive. Set, or `aspen.cache.disk_size` set, gives the node its own cache instead of
    * lucene-aspen's JVM-wide `BlockCache.shared`
    */
  val CacheMemorySize: Setting[ByteSizeValue] = Setting.byteSizeSetting("aspen.cache.memory_size",
    ByteSizeValue.ofBytes(BlockCache.DefaultMaxBytes), ByteSizeValue.ofBytes(1), ByteSizeValue.ofBytes(Long.MaxValue),
    Setting.Property.NodeScope)

  /** The bound of the block cache's disk tier (`DiskCacheOptions.maxBytes`), under the node's first data path, on
    * nodes with the data role only. `0b`, the default: no disk tier
    */
  val CacheDiskSize: Setting[ByteSizeValue] = Setting.byteSizeSetting("aspen.cache.disk_size",
    ByteSizeValue.ofBytes(0), ByteSizeValue.ofBytes(0), ByteSizeValue.ofBytes(Long.MaxValue),
    Setting.Property.NodeScope)

  private val DefaultPrewarm = PrewarmOptions()

  /** The most bytes one warm of new segments reads (`PrewarmOptions.maxBytes`), lucene-aspen's default unless set;
    * zero disables warming
    */
  val PrewarmMaxBytes: Setting[ByteSizeValue] = Setting.byteSizeSetting("aspen.prewarm.max_bytes",
    ByteSizeValue.ofBytes(DefaultPrewarm.maxBytes), ByteSizeValue.ofBytes(0), ByteSizeValue.ofBytes(Long.MaxValue),
    Setting.Property.NodeScope)

  /** How long a refresh waits for one warm of new segments (`PrewarmOptions.timeout`), lucene-aspen's default unless
    * set; zero disables warming
    */
  val PrewarmTimeout: Setting[TimeValue] = Setting.timeSetting("aspen.prewarm.timeout",
    TimeValue.timeValueMillis(DefaultPrewarm.timeout.toMillis), TimeValue.ZERO, Setting.Property.NodeScope)

  def all: Seq[Setting[?]] = Seq(ClientConfig, MetadataAllocator, ContentAllocator, ChunkSize, CacheMemorySize,
    CacheDiskSize, PrewarmMaxBytes, PrewarmTimeout)

  /** lucene-aspen's default warming options, with the limits of `aspen.prewarm.*` */
  def prewarmOptions(settings: Settings): PrewarmOptions =
    DefaultPrewarm.copy(maxBytes = PrewarmMaxBytes.get(settings).getBytes,
      timeout = PrewarmTimeout.get(settings).millis.millis)

  /** The keys of the block cache and warming settings that `settings` sets, in `all`'s order: those that mean nothing
    * on a node without an Aspen client
    */
  def cacheSettingsSet(settings: Settings): Seq[String] =
    Seq(CacheMemorySize, CacheDiskSize, PrewarmMaxBytes, PrewarmTimeout).filter(_.exists(settings)).map(_.getKey)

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
