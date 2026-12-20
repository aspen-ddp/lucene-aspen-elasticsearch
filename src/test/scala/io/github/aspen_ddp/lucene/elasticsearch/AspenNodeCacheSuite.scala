package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{BlockCache, DiskCacheInUse}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.IOUtils
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}
import scala.util.Try

/** `AspenNodeCache.build`: the node's block cache from its settings, or `None` to keep `BlockCache.shared` */
class AspenNodeCacheSuite extends AnyFunSuite:
  EsLogging.ensure()
  private val MiB = 1024L * 1024
  private val Plenty = 1L << 40

  /** Runs `body` with a fresh data path, closing every cache it built */
  private def withDataPath(body: (Path, (Settings, Boolean, Long) => Option[BlockCache]) => Unit): Unit =
    val dataPath = Files.createTempDirectory("aspen-node-cache")
    val built = scala.collection.mutable.Buffer[BlockCache]()
    try
      body(dataPath, (s, dataNode, limit) =>
        val c = AspenNodeCache.build(s, dataPath, dataNode, limit)
        c.foreach(built += _)
        c)
    finally
      built.foreach(c => Try(c.close()))
      Try(IOUtils.rm(dataPath))

  private def settings(kv: (String, String)*): Settings =
    kv.foldLeft(Settings.builder())((b, e) => b.put(e._1, e._2)).build()

  private def folder(dataPath: Path): Path = dataPath.resolve(AspenNodeCache.DiskFolder)

  test("no cache setting keeps the shared cache"):
    withDataPath: (dataPath, build) =>
      assert(build(Settings.EMPTY, true, Plenty).isEmpty)
      assert(!Files.exists(folder(dataPath)))

  test("prewarm settings alone keep the shared cache"):
    withDataPath: (_, build) =>
      assert(build(settings("aspen.prewarm.max_bytes" -> "1mb"), true, Plenty).isEmpty)

  test("a memory size gives the node its own memory-only cache"):
    withDataPath: (dataPath, build) =>
      val c = build(settings("aspen.cache.memory_size" -> "32mb"), true, Plenty).get
      assert(c ne BlockCache.shared)
      assert(c.memoryStats.capacity == 32 * MiB)
      assert(!Files.exists(folder(dataPath)))

  test("a disk size adds a disk tier under the data path"):
    withDataPath: (dataPath, build) =>
      val c = build(settings("aspen.cache.disk_size" -> "10mb"), true, Plenty).get
      assert(c.memoryStats.capacity == BlockCache.DefaultMaxBytes)
      assert(Files.isDirectory(folder(dataPath)))

  test("a disk size on a node without the data role builds no tier"):
    withDataPath: (dataPath, build) =>
      assert(build(settings("aspen.cache.disk_size" -> "10mb"), false, Plenty).isDefined)
      assert(!Files.exists(folder(dataPath)))

  test("a memory size over the direct memory limit fails, naming the setting"):
    withDataPath: (_, build) =>
      val e = intercept[IllegalArgumentException](build(settings("aspen.cache.memory_size" -> "64mb"), true, 32 * MiB))
      assert(e.getMessage.contains("aspen.cache.memory_size"))

  test("a memory size over half the direct memory limit is allowed"):
    withDataPath: (_, build) =>
      assert(build(settings("aspen.cache.memory_size" -> "48mb"), true, 64 * MiB).isDefined)

  test("an unknown direct memory limit skips the check"):
    withDataPath: (_, build) =>
      assert(build(settings("aspen.cache.memory_size" -> "64mb"), true, 0L).isDefined)

  test("a disk tier in use fails, naming the setting"):
    withDataPath: (_, build) =>
      val s = settings("aspen.cache.disk_size" -> "10mb")
      build(s, true, Plenty)
      val e = intercept[IllegalArgumentException](build(s, true, Plenty))
      assert(e.getMessage.contains("aspen.cache.disk_size"))
      assert(e.getCause.isInstanceOf[DiskCacheInUse])

  test("directMemoryMax reads the JVM's direct memory limit, or 0 when unknown"):
    val max = AspenNodeCache.directMemoryMax()
    assert(max >= 0)
    val option = java.lang.management.ManagementFactory.getRuntimeMXBean.getInputArguments
    if option.stream().anyMatch(_.startsWith("-XX:MaxDirectMemorySize=")) then assert(max > 0)

  test("the direct memory check names the memory size's default when it is not set"):
    withDataPath: (_, build) =>
      val e = intercept[IllegalArgumentException](build(settings("aspen.cache.disk_size" -> "10mb"), true, 128 * MiB))
      assert(e.getMessage.contains("aspen.cache.memory_size"))
      assert(e.getMessage.contains("default"))

  test("a node's own cache is logged with its sizes and the direct memory limit it was checked against"):
    withDataPath: (_, build) =>
      LogCapture(AspenNodeCache.getClass): logged =>
        build(settings("aspen.cache.memory_size" -> "32mb", "aspen.cache.disk_size" -> "10mb"), true, 1024 * MiB)
        build(settings("aspen.cache.memory_size" -> "16mb"), false, 0L)
        val lines = logged().filter(_.contains("block cache"))
        assert(lines.exists(l => l.contains(s"${32 * MiB}") && l.contains(s"${10 * MiB}") && l.contains(s"${1024 * MiB}")),
          lines)
        assert(lines.exists(l => l.contains(s"${16 * MiB}") && l.contains("unknown")), lines)
