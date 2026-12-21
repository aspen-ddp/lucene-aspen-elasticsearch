package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.MirrorOptions
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.{LogEvent, Logger}
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.lucene.store.{AlreadyClosedException, ByteBuffersDirectory, Directory, FilterDirectory}
import org.elasticsearch.cluster.routing.allocation.DiskThresholdSettings
import org.elasticsearch.common.logging.Loggers
import org.elasticsearch.common.settings.{ClusterSettings, Settings}
import org.elasticsearch.common.unit.ByteSizeValue
import org.elasticsearch.core.IOUtils
import org.elasticsearch.index.Index
import org.elasticsearch.index.shard.{ShardId, ShardPath}
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.nio.file.attribute.{FileAttributeView, FileStoreAttributeView}
import java.nio.file.{FileStore, Files, Path}
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.{ExecutionContext, Promise}
import scala.jdk.CollectionConverters.*

class AspenMirrorsSuite extends AnyFunSuite with Matchers with Eventually:
  EsLogging.ensure()

  private val GiB = 1024L * 1024 * 1024

  /** A file system of `total` bytes */
  private def fileStore(total: Long): FileStore = new FileStore:
    override def name(): String = "test"
    override def `type`(): String = "test"
    override def isReadOnly: Boolean = false
    override def getTotalSpace: Long = total
    override def getUsableSpace: Long = total
    override def getUnallocatedSpace: Long = total
    override def supportsFileAttributeView(t: Class[? <: FileAttributeView]): Boolean = false
    override def supportsFileAttributeView(n: String): Boolean = false
    override def getFileStoreAttributeView[V <: FileStoreAttributeView](t: Class[V]): V = null.asInstanceOf[V]
    override def getAttribute(attribute: String): Object = null

  private def thresholds(low: String, high: String, flood: String, enabled: Boolean = true): DiskThresholdSettings =
    new DiskThresholdSettings(
      Settings.builder()
        .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.getKey, enabled)
        .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_WATERMARK_SETTING.getKey, low)
        .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_HIGH_DISK_WATERMARK_SETTING.getKey, high)
        .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_FLOOD_STAGE_WATERMARK_SETTING.getKey, flood)
        .build(),
      new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))

  private def withShardPath[T](body: ShardPath => T): T =
    val root = Files.createTempDirectory("aspen-mirrors")
    try body(AspenMirrorsSuite.shardPath(root, "uuid", 0))
    finally AspenMirrorsSuite.cleanUp(root)

  private def trashEntries(path: ShardPath): Seq[String] =
    val trash = AspenMirrors.trash(path.getRootDataPath)
    if Files.exists(trash) then entries(trash) else Seq.empty

  private def entries(dir: Path): Seq[String] =
    val s = Files.list(dir)
    try s.iterator.asScala.map(_.getFileName.toString).toSeq
    finally s.close()

  test("the mirror folder is aspen-mirror under the shard's data path"):
    withShardPath: path =>
      AspenMirrors.Folder shouldBe "aspen-mirror"
      AspenMirrors.folder(path) shouldBe path.getDataPath.resolve("aspen-mirror")

  test("floorBytes: a 90% high watermark keeps 10% of the file system's total free"):
    AspenMirrors.floorBytes(thresholds("85%", "90%", "95%"), fileStore(100 * GiB)) shouldBe 10 * GiB

  test("floorBytes: a 0.9 ratio is the same as 90%"):
    AspenMirrors.floorBytes(thresholds("0.85", "0.9", "0.95"), fileStore(100 * GiB)) shouldBe 10 * GiB

  test("floorBytes: an absolute high watermark is used as is"):
    AspenMirrors.floorBytes(thresholds("60gb", "50gb", "40gb"), fileStore(1000 * GiB)) shouldBe 50 * GiB

  test("floorBytes: no floor when disk thresholds are disabled"):
    AspenMirrors.floorBytes(thresholds("85%", "90%", "95%", enabled = false), fileStore(100 * GiB)) shouldBe 0L

  test("floorBytes follows a dynamic update of the high watermark"):
    val clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
    val t = new DiskThresholdSettings(Settings.EMPTY, clusterSettings)
    AspenMirrors.floorBytes(t, fileStore(100 * GiB)) shouldBe 10 * GiB
    clusterSettings.applySettings(Settings.builder()
      .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_WATERMARK_SETTING.getKey, "70%")
      .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_HIGH_DISK_WATERMARK_SETTING.getKey, "80%")
      .build())
    AspenMirrors.floorBytes(t, fileStore(100 * GiB)) shouldBe 20 * GiB

  test("floorBytes: a 95% high watermark on a 1000-byte file system is what Elasticsearch's high stage gives"):
    val t = thresholds("90%", "95%", "97%")
    val expected = t.getFreeBytesThresholdHighStage(ByteSizeValue.ofBytes(1000L)).getBytes
    expected should be > 0L
    AspenMirrors.floorBytes(t, fileStore(1000L)) shouldBe expected

  test("floorBytes: an absolute 1gb high watermark is 1073741824"):
    AspenMirrors.floorBytes(thresholds("2gb", "1gb", "500mb"), fileStore(1000 * GiB)) shouldBe 1073741824L

  test("the trash folder is aspen-mirror-trash under the node's data path, outside every shard folder"):
    withShardPath: path =>
      AspenMirrors.trash(path.getRootDataPath) shouldBe path.getRootDataPath.resolve("aspen-mirror-trash")
      assert(!AspenMirrors.trash(path.getRootDataPath).startsWith(path.getDataPath.getParent))

  test("deleteLeftover moves a mirror folder with files out of the shard folder at once, then deletes it"):
    withShardPath: path =>
      val folder = AspenMirrors.folder(path)
      val nested = Files.createDirectories(folder.resolve("index-id"))
      Files.write(nested.resolve("file-1"), Array.fill[Byte](1024)(1))
      Files.write(nested.resolve("mirror.lock"), Array.emptyByteArray)
      Files.createDirectories(path.getDataPath.resolve("index"))
      AspenMirrors.deleteLeftover(path)
      // Nothing of the mirror is left under the shard folder: Elasticsearch may delete it at once without a collision
      entries(path.getDataPath) shouldBe Seq("index")
      IOUtils.rm(path.getDataPath)
      eventually(timeout(Span(10, Seconds))):
        trashEntries(path) shouldBe empty

  test("deleteLeftover keeps the folder of an open no longer wanted"):
    withShardPath: path =>
      val folder = AspenMirrors.folder(path)
      Files.write(Files.createDirectories(folder.resolve("index-id")).resolve("file-1"), Array.fill[Byte](16)(1))
      AspenMirrors.deleteLeftover(path, () => false)
      assert(Files.isDirectory(folder))
      trashEntries(path) shouldBe empty
      AspenMirrors.deleteLeftover(path, () => true)
      assert(!Files.exists(folder))

  test("deleteLeftover tolerates a shard without a mirror folder"):
    withShardPath: path =>
      AspenMirrors.deleteLeftover(path)
      assert(!Files.exists(AspenMirrors.folder(path)))

  test("sweepTrash deletes the trash a crash left under each data path"):
    withShardPath: path =>
      val left = Files.createDirectories(AspenMirrors.trash(path.getRootDataPath).resolve("crashed").resolve("id"))
      Files.write(left.resolve("file-1"), Array.fill[Byte](16)(1))
      AspenMirrors.sweepTrash(Seq(path.getRootDataPath, path.getRootDataPath.resolve("no-such-path")))
      eventually(timeout(Span(10, Seconds))):
        trashEntries(path) shouldBe empty

  test("deleteLeftover also deletes the trash a crash left"):
    withShardPath: path =>
      val left = Files.createDirectories(AspenMirrors.trash(path.getRootDataPath).resolve("crashed"))
      Files.write(left.resolve("file-1"), Array.fill[Byte](16)(1))
      AspenMirrors.deleteLeftover(path)
      eventually(timeout(Span(10, Seconds))):
        trashEntries(path) shouldBe empty

  test("a hot shard's mirror: under its folder, never waiting on open, serve-first as set, the watermark's floor"):
    withShardPath: path =>
      val t = thresholds("60gb", "50gb", "40gb")
      val m = AspenMirrors.mirrorOptions(serveFirst = true, t)(path)
      m.path shouldBe os.Path(AspenMirrors.folder(path))
      m.waitOnOpen shouldBe false
      m.showBeforeLocal shouldBe true
      m.minFreeBytes() shouldBe 50 * GiB
      // Not the library's default (a FileStore read): Elasticsearch's Environment reads the folder's file system
      (m.usableSpace should not be MirrorOptions.FileStoreUsableSpace)
      Files.createDirectories(path.getDataPath)
      m.usableSpace(os.Path(path.getDataPath)) should be > 0L
      AspenMirrors.mirrorOptions(serveFirst = false, t)(path).showBeforeLocal shouldBe false

  test("mirrorOptions: a file system that cannot be found gives floor 0, logged at debug"):
    val root = Files.createTempDirectory("aspen-mirrors")
    try
      val path = AspenMirrorsSuite.shardPath(root, "uuid", 0)
      IOUtils.rm(root.resolve("nodes"))
      val messages = ConcurrentLinkedQueue[String]()
      val appender = new AbstractAppender("capture-mirrors", null, null, true, Property.EMPTY_ARRAY):
        override def append(event: LogEvent): Unit = messages.add(event.getMessage.getFormattedMessage)
      appender.start()
      val logger = LogManager.getLogger(AspenMirrors.getClass).asInstanceOf[Logger]
      val level = logger.getLevel
      logger.setAdditive(false)
      Loggers.setLevel(logger, Level.DEBUG)
      Loggers.addAppender(logger, appender)
      try
        val m = AspenMirrors.mirrorOptions(serveFirst = false, thresholds("60gb", "50gb", "40gb"))(path)
        m.minFreeBytes() shouldBe 0L
        messages.asScala.exists(_.contains("its file system is unknown")) shouldBe true
        // Once the data path exists the floor is found
        Files.createDirectories(path.getDataPath)
        m.minFreeBytes() should be > 0L
      finally
        Loggers.removeAppender(logger, appender)
        Loggers.setLevel(logger, level)
        logger.setAdditive(true)
        appender.stop()
    finally AspenMirrorsSuite.cleanUp(root)

  test("a custom data path shard's leftover goes to the trash under its own root, which the sweep empties"):
    val root = Files.createTempDirectory("aspen-mirrors-custom")
    try
      val dataPath = Files.createDirectories(root.resolve("custom").resolve("uuid").resolve("0"))
      val statePath = Files.createDirectories(root.resolve("node").resolve("indices").resolve("uuid").resolve("0"))
      val path = new ShardPath(true, dataPath, statePath, new ShardId(new Index("aspen-index", "uuid"), 0))
      path.getRootDataPath shouldBe root.resolve("custom")
      AspenMirrors.trash(path.getRootDataPath) shouldBe root.resolve("custom").resolve("aspen-mirror-trash")
      val nested = Files.createDirectories(AspenMirrors.folder(path).resolve("index-id"))
      Files.write(nested.resolve("file-1"), Array.fill[Byte](16)(1))
      AspenMirrors.deleteLeftover(path)
      assert(!Files.exists(AspenMirrors.folder(path)))
      AspenMirrors.sweepTrash(Seq(path.getRootDataPath))
      eventually(timeout(Span(10, Seconds))):
        trashEntries(path) shouldBe empty
    finally
      IOUtils.rm(root)

  test("deleteLeftover keeps a mirror folder that is in use, and moves it once the directory is closed"):
    withShardPath: path =>
      given ExecutionContext = ExecutionContext.global
      val folder = AspenMirrors.folder(path)
      Files.createDirectories(folder)
      Files.write(folder.resolve("file-1"), Array[Byte](1))
      // Like Lucene's file-backed directories, fails once closed
      val dir: Directory = new FilterDirectory(new ByteBuffersDirectory()):
        @volatile private var closed = false
        override def getPendingDeletions: java.util.Set[String] =
          if closed then throw new AlreadyClosedException("closed")
          super.getPendingDeletions
        override def close(): Unit =
          closed = true
          super.close()
      AspenMirrors.opening(folder, scala.concurrent.Future.successful(dir))
      eventually(timeout(Span(10, Seconds)))(AspenMirrors.inUse(folder) shouldBe true)
      AspenMirrors.deleteLeftover(path)
      assert(Files.exists(folder))
      dir.close()
      // The use is marked done by the open's completion callback, so it turns false once that is recorded and the
      // directory is seen closed
      eventually(timeout(Span(10, Seconds)))(AspenMirrors.inUse(folder) shouldBe false)
      AspenMirrors.deleteLeftover(path)
      assert(!Files.exists(folder))

  test("a pending opening counts as in use until its future fails"):
    withShardPath: path =>
      given ExecutionContext = ExecutionContext.global
      val folder = AspenMirrors.folder(path)
      val promise = Promise[Directory]()
      AspenMirrors.opening(folder, promise.future)
      AspenMirrors.inUse(folder) shouldBe true
      promise.failure(new RuntimeException("open failed"))
      eventually(timeout(Span(10, Seconds)))(AspenMirrors.inUse(folder) shouldBe false)

object AspenMirrorsSuite:
  /** Shard `shard` of index `uuid` under `root` laid out as a node's data path: `root/nodes/0/indices/<uuid>/<shard>`,
    * whose root data path is `root/nodes/0`
    */
  def shardPath(root: Path, uuid: String, shard: Int): ShardPath =
    val dataPath = Files.createDirectories(
      root.resolve("nodes").resolve("0").resolve("indices").resolve(uuid).resolve(shard.toString))
    new ShardPath(false, dataPath, dataPath, new ShardId(new Index("aspen-index", uuid), shard))

  /** Waits (up to 10 s) for `AspenMirrors`' background deletion of the trash under `root` to finish, then removes
    * `root`: both deleting the trash at once would collide
    */
  def cleanUp(root: Path): Unit =
    val trash = AspenMirrors.trash(root.resolve("nodes").resolve("0"))
    val deadline = System.nanoTime() + 10_000_000_000L
    def empty = !Files.exists(trash) || { val s = Files.list(trash); try s.findAny.isEmpty finally s.close() }
    while !empty && System.nanoTime() < deadline do Thread.sleep(50)
    IOUtils.rm(root)
