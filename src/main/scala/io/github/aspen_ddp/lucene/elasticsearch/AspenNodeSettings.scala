package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.{BlockCache, IndexConfig, PrewarmOptions}
import org.elasticsearch.cluster.node.DiscoveryNode
import org.elasticsearch.common.settings.{Setting, Settings}
import org.elasticsearch.common.unit.{ByteSizeUnit, ByteSizeValue}
import org.elasticsearch.core.TimeValue

import java.nio.file.Path
import java.util.UUID
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** The plugin's node settings: the node's Aspen client, where new shard indexes are created, the node's block cache and
  * warming limits, its tier and copies, and whether the cluster state is in Aspen. Every node that may host Aspen
  * shards, or be elected master, needs the same client and index values. See "One Aspen client per node" in
  * docs/superpowers/specs/2026-12-18-store-design.md, and docs/Design.md, "Caches and warming" and "Cluster state in
  * Aspen"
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

  /** The node's tier: `hot` nodes keep a full local mirror of the shards they host, `warm` nodes read from Aspen
    * through the block cache. Must be `hot` or `warm`. Unset, it comes from the node's roles (`tierFromRoles`)
    */
  val NodeTier: Setting[String] = new Setting[String]("aspen.node.tier", (s: Settings) => tierFromRoles(s),
    (value: String) =>
      if value == "hot" || value == "warm" then value
      else throw new IllegalArgumentException(s"aspen.node.tier must be hot or warm, not \"$value\""),
    Setting.Property.NodeScope)

  /** The tier a node with these settings' roles gets when `aspen.node.tier` is unset: `hot` when the roles include
    * `data_hot` and none of `data`, `data_warm`, `data_cold`, `data_frozen` (`data_content` does not count); `warm`
    * otherwise. A node with the default roles carries `data`, a member of every tier, so it is warm
    */
  def tierFromRoles(settings: Settings): String =
    val roles = DiscoveryNode.getRolesFromSettings(settings).asScala.map(_.roleName).toSet
    if roles.contains("data_hot") && Set("data", "data_warm", "data_cold", "data_frozen").forall(!roles.contains(_))
    then "hot"
    else "warm"

  /** Whether a hot node's shard copy serves before its local mirror is complete, reading what is not yet local from
    * Aspen while it downloads; true unless set. When false, mirrors show only commits and refreshes that are local,
    * and a new hot copy waits for its local copy before it serves (`AspenServeFirstWait`), within the limits below.
    *
    * '''Serve-first off is a preference, not a guarantee.''' Operators may read `aspen.mirror.serve_first: false` as
    * "a hot copy never serves until it is fully local". It does not mean that:
    *  - ''A bounded wait.'' A peer recovery target on a hot node (a new replica, or a relocation target) waits for its
    *    local copy before its recovery contacts its source, but at most `effectiveWait`: `aspen.mirror.wait_timeout`
    *    (20 minutes by default, about 120 GB at 100 MB/s), capped at one minute under
    *    `indices.recovery.recovery_activity_timeout` (30 minutes by default), past which Elasticsearch fails a recovery
    *    that shows no activity. Raising the wait past that cap needs `indices.recovery.recovery_activity_timeout`
    *    raised too. Without a bound, a shard larger than the node's free space, a download held back by the disk
    *    floor or a slow Aspen system would leave a relocation or a new replica stuck for good, with nothing to show
    *    the operator but a recovery that never ends.
    *  - ''Serve, not fail, at the limit.'' Past the wait, or as soon as the free-space floor (the high disk watermark)
    *    holds the download back, the copy serves anyway, reading what is not local from Aspen as every warm copy
    *    does, and logs one warning naming the shard, about how many bytes are still remote, and why. Failing the
    *    recovery instead would be retried `index.allocation.max_retries` times, each retry meeting the same download
    *    and disk, then leave the shard unassigned until `_cluster/reroute?retry_failed`: a new replica would leave
    *    the index yellow. Remote reads are always correct, so serving is the safer failure. Likewise, while the
    *    floor holds a serving hot replica's downloads back, it shows each refresh at once, reading remotely, rather
    *    than staying on an old point.
    *  - ''Never on promotion or a primary's recovery.'' A promoted replica, a primary recovering after a restart and a
    *    lost primary allocated on another node never wait, whatever the setting: until a promotion finishes the shard
    *    takes no writes, and until a primary's recovery finishes it serves nothing (it is red), so a wait of up to 20
    *    minutes would turn a failover of seconds into an outage. Only new replicas and relocation targets wait, while
    *    the existing copy keeps serving.
    *
    * A waiting recovery holds its node's incoming recovery slot (and, for a relocation, the source's outgoing slot)
    * for up to the wait, throttling other recoveries on those nodes. See "Serve-first off is a preference, not a
    * guarantee" in docs/Design.md
    */
  val MirrorServeFirst: Setting[java.lang.Boolean] =
    Setting.boolSetting("aspen.mirror.serve_first", true, Setting.Property.NodeScope)

  /** The longest a new replica or relocation target on a hot node waits for its local copy with serve-first off; 20m
    * unless set. `effectiveWait` caps it at one minute under `indices.recovery.recovery_activity_timeout`
    */
  val MirrorWaitTimeout: Setting[TimeValue] = Setting.timeSetting("aspen.mirror.wait_timeout",
    TimeValue.timeValueMinutes(20), TimeValue.ZERO, Setting.Property.NodeScope)

  /** Which copies of separated indices (`index.aspen.primary_searchable: false`) the node takes: `all`, unless set, or
    * only their primaries (`index`) or only their search replicas (`search`). Other indices ignore it. See
    * `AspenCopiesDecider`
    */
  val NodeCopies: Setting[String] = new Setting[String]("aspen.node.copies", "all",
    (value: String) =>
      if Set("all", "index", "search").contains(value) then value
      else throw new IllegalArgumentException(s"aspen.node.copies must be all, index or search, not \"$value\""),
    Setting.Property.NodeScope)

  /** The node attribute that carries `aspen.node.copies` to the master */
  val CopiesAttribute = "aspen_copies"

  /** The settings that publish `aspen.node.copies` as the node attribute `CopiesAttribute`: none for `all`, so a
    * cluster that does not use the setting shows no attribute. Throws if the attribute is set by hand, as it would
    * disagree with the setting
    */
  def copiesAttribute(settings: Settings): Settings =
    val key = s"node.attr.$CopiesAttribute"
    if settings.hasValue(key) then
      throw new IllegalArgumentException(s"$key must not be set: set ${NodeCopies.getKey}, which publishes it")
    NodeCopies.get(settings) match
      case "all" => Settings.EMPTY
      case copies => Settings.builder().put(key, copies).build()

  /** Whether the cluster keeps its state in Aspen, false unless set: chosen when a cluster is created, and the same on
    * every node of it, whatever its roles. `AspenClusterStateGuards` checks what it needs. See "Cluster state in Aspen"
    * in docs/Design.md
    */
  val ClusterStateEnabled: Setting[java.lang.Boolean] =
    Setting.boolSetting("aspen.cluster_state.enabled", false, Setting.Property.NodeScope)

  /** How often the master of a cluster in the mode writes a heartbeat to Aspen; 15s unless set */
  val HeartbeatFrequency: Setting[TimeValue] = Setting.timeSetting("aspen.cluster_state.heartbeat_frequency",
    TimeValue.timeValueSeconds(15), TimeValue.timeValueSeconds(1), Setting.Property.NodeScope)

  /** After how many heartbeat intervals without one another node may stand for election; 2 unless set. It also bounds
    * from below how long a cluster is without a master after losing one
    */
  val MaxMissedHeartbeats: Setting[Integer] =
    Setting.intSetting("aspen.cluster_state.max_missed_heartbeats", 2, 1, Setting.Property.NodeScope)

  def all: Seq[Setting[?]] = Seq(ClientConfig, MetadataAllocator, ContentAllocator, ChunkSize, CacheMemorySize,
    CacheDiskSize, PrewarmMaxBytes, PrewarmTimeout, NodeTier, MirrorServeFirst, MirrorWaitTimeout, NodeCopies,
    ClusterStateEnabled, HeartbeatFrequency, MaxMissedHeartbeats)

  def isHot(settings: Settings): Boolean = NodeTier.get(settings) == "hot"

  /** The wait of serve-first off: `waitTimeout` (`aspen.mirror.wait_timeout`), at most one minute under
    * `activityTimeout`, the current `indices.recovery.recovery_activity_timeout` (a dynamic setting, which fails a
    * recovery idle that long), and at least 0
    */
  def effectiveWait(waitTimeout: TimeValue, activityTimeout: TimeValue): FiniteDuration =
    math.max(0L, math.min(waitTimeout.millis, activityTimeout.millis - 60000L)).millis

  /** lucene-aspen's default warming options, with the limits of `aspen.prewarm.*` */
  def prewarmOptions(settings: Settings): PrewarmOptions =
    DefaultPrewarm.copy(maxBytes = PrewarmMaxBytes.get(settings).getBytes,
      timeout = PrewarmTimeout.get(settings).millis.millis)

  /** The keys of the block cache, warming and hot tier settings that `settings` sets, in `all`'s order: those that
    * mean nothing on a node without an Aspen client. A tier derived from the roles is not set. `aspen.node.copies` is
    * not among them: the master places copies by it whether or not the node has a client
    */
  def clientOnlySettingsSet(settings: Settings): Seq[String] =
    Seq(CacheMemorySize, CacheDiskSize, PrewarmMaxBytes, PrewarmTimeout, NodeTier, MirrorServeFirst,
      MirrorWaitTimeout).filter(_.exists(settings)).map(_.getKey)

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
