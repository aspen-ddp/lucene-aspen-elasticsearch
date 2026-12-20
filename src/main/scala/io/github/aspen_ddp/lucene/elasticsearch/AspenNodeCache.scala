package io.github.aspen_ddp.lucene.elasticsearch

import com.sun.management.HotSpotDiagnosticMXBean
import io.github.aspen_ddp.lucene.{BlockCache, DiskCacheInUse, DiskCacheOptions}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.logging.LogManager

import java.io.IOException
import java.lang.management.ManagementFactory
import java.nio.file.Path

/** The node's block cache, built from its settings once per node (`AspenPlugin.startAspen`): `None`, the JVM-wide
  * `BlockCache.shared` as before, unless `aspen.cache.memory_size` or `aspen.cache.disk_size` is set. See
  * docs/Design.md, "Caches and warming"
  */
object AspenNodeCache:
  private val log = LogManager.getLogger(AspenNodeCache.getClass)

  /** The disk tier's folder, under the node's first data path */
  val DiskFolder = "aspen-cache"

  /** The node's own cache, or `None` to keep `BlockCache.shared`. Fails `IllegalArgumentException` naming the setting
    * when the memory size exceeds `directMemoryMax` (the JVM's direct memory limit; 0 when unknown, skipping the
    * check), or when the disk tier cannot be opened (another cache holds it, an I/O failure). Logs the cache built,
    * with the limit it was checked against, at info
    *
    * @param dataPath        the node's first data path, the disk tier's parent
    * @param dataNode        whether the node has a data role: only data nodes read blocks, so only they get a tier
    * @param directMemoryMax the JVM's direct memory limit in bytes, which the off-heap memory tier counts against
    */
  def build(settings: Settings, dataPath: Path, dataNode: Boolean, directMemoryMax: Long): Option[BlockCache] =
    val memoryKey = AspenNodeSettings.CacheMemorySize.getKey
    val diskKey = AspenNodeSettings.CacheDiskSize.getKey
    if !AspenNodeSettings.CacheMemorySize.exists(settings) && !AspenNodeSettings.CacheDiskSize.exists(settings) then
      None
    else
      val memory = AspenNodeSettings.CacheMemorySize.get(settings).getBytes
      val diskBytes = AspenNodeSettings.CacheDiskSize.get(settings).getBytes
      // The memory size as set, or said to be the default: setting the disk tier alone gives a node its own cache of
      // the default memory size, which the operator may not have chosen
      val memoryDesc =
        if AspenNodeSettings.CacheMemorySize.exists(settings) then s"$memoryKey ($memory bytes)"
        else s"$memoryKey (its default, $memory bytes, as $diskKey is set)"
      if directMemoryMax <= 0 then
        log.debug(s"The JVM's direct memory limit is unknown: $memoryDesc is not checked against it")
      else if memory > directMemoryMax then
        throw new IllegalArgumentException(s"$memoryDesc exceeds the JVM's direct memory limit " +
          s"($directMemoryMax bytes, -XX:MaxDirectMemorySize), which the off-heap block cache counts against")
      else if memory > directMemoryMax / 2 then
        log.warn(s"$memoryDesc is over half the JVM's direct memory limit ($directMemoryMax bytes), " +
          "which Netty and other direct buffers share")
      val path = dataPath.resolve(DiskFolder)
      val disk =
        if diskBytes > 0 && dataNode then
          Some(DiskCacheOptions(os.Path(path.toAbsolutePath), diskBytes))
        else
          if diskBytes > 0 then
            log.info(s"$diskKey is ignored on a node without a data role: it reads no Aspen blocks")
          None
      val cache =
        try new BlockCache(memory, disk)
        catch
          case e @ (_: DiskCacheInUse | _: IOException) =>
            throw new IllegalArgumentException(s"$diskKey: cannot open the block cache's disk tier at $path", e)
      val limit = if directMemoryMax > 0 then s"$directMemoryMax bytes" else "unknown"
      val tier = disk.fold("no disk tier")(d => s"a disk tier of ${d.maxBytes} bytes at $path")
      log.info(s"The node's block cache: $memory bytes off-heap and $tier; the JVM's direct memory limit: $limit")
      Some(cache)

  /** The JVM's direct memory limit in bytes (its `MaxDirectMemorySize` option, read as Elasticsearch's `JvmInfo` reads
    * it, whose `Mem` has no getter for it); 0 when unset or unreadable (any failure is logged at debug), which skips
    * the check in `build`. Elasticsearch's launcher sets it to half the heap unless the operator does
    */
  def directMemoryMax(): Long =
    try
      ManagementFactory.getPlatformMXBean(classOf[HotSpotDiagnosticMXBean])
        .getVMOption("MaxDirectMemorySize").getValue.toLong
    catch
      case e: Throwable if scala.util.control.NonFatal(e) || e.isInstanceOf[LinkageError] =>
        log.debug("Cannot read the JVM's direct memory limit (MaxDirectMemorySize)", e)
        0L
