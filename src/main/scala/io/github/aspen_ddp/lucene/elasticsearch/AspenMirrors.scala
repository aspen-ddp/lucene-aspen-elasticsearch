package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.MirrorOptions
import org.apache.logging.log4j.LogManager
import org.apache.lucene.store.{AlreadyClosedException, Directory}
import org.elasticsearch.cluster.routing.allocation.DiskThresholdSettings
import org.elasticsearch.common.unit.ByteSizeValue
import org.elasticsearch.core.IOUtils
import org.elasticsearch.env.Environment
import org.elasticsearch.index.shard.ShardPath

import java.lang.ref.WeakReference
import java.nio.file.{FileStore, Files, Path, StandardCopyOption}
import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit}
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import scala.util.{Success, Try}

/** The local mirrors of hot nodes' shards: each shard's mirror lives in its own shard folder
  * (`<shard data path>/aspen-mirror`), so Elasticsearch removes it with the shard folder (`IndicesStore` once the shard is
  * active elsewhere, index deletion). A shard never needs its mirror to recover. See "This plugin" in
  * docs/superpowers/specs/2026-12-20-hot-and-warm-tiers-design.md
  */
object AspenMirrors:
  private val log = LogManager.getLogger(AspenMirrors.getClass)

  /** The mirror's folder name under a shard's data path */
  val Folder = "aspen-mirror"

  /** The folder, under a node's data path (beside `aspen-cache`), that leftover mirrors are moved to before they are
    * deleted in the background. Outside every shard and index folder, so Elasticsearch never deletes it, nor collides
    * with its deletion
    */
  val TrashFolder = "aspen-mirror-trash"

  def folder(shardPath: ShardPath): Path = shardPath.getDataPath.resolve(Folder)

  /** The trash folder under `rootDataPath` (a node's data path, `ShardPath.getRootDataPath`) */
  def trash(rootDataPath: Path): Path = rootDataPath.resolve(TrashFolder)

  /** The free bytes the mirror keeps on `fileStore` under the high disk watermark: an absolute watermark as is, a
    * percentage or ratio as that share of the file system's total size (90% used: 10% free), as Elasticsearch's
    * `DiskThresholdSettings.getFreeBytesThresholdHighStage` gives it (honouring the high stage's max headroom); 0, no
    * floor, when the disk thresholds are disabled
    */
  def floorBytes(thresholds: DiskThresholdSettings, fileStore: FileStore): Long =
    if !thresholds.isEnabled then
      0L
    else
      thresholds.getFreeBytesThresholdHighStage(ByteSizeValue.ofBytes(fileStore.getTotalSpace)).getBytes

  /** A hot node's mirror of the shard at `shardPath`: under its shard folder, opening without waiting for downloads
    * (`newDirectory` runs on the cluster applier thread), showing new commits before they are local when
    * `serveFirst`, and keeping `floorBytes` of `thresholds` free on the shard's file system, read at each check. If
    * that file system cannot be found the floor is 0 until it can. The file system is read through `Environment`'s
    * `getFileStore`, and the usable space through `Environment.getUsableSpace`: Elasticsearch's own entitlements
    * cover both (a plugin cannot be granted `read_store_attributes`, which the library's own `FileStore` reads would
    * need)
    */
  def mirrorOptions(serveFirst: Boolean, thresholds: DiskThresholdSettings)(shardPath: ShardPath): MirrorOptions =
    val dataPath = shardPath.getDataPath
    @volatile var store: Option[FileStore] = Try(Environment.getFileStore(dataPath)).toOption
    val floor = () =>
      try
        val s = store.getOrElse:
          val found = Environment.getFileStore(dataPath)
          store = Some(found)
          found
        floorBytes(thresholds, s)
      catch
        case NonFatal(e) =>
          log.debug(s"No free-space floor for the mirror under $dataPath: its file system is unknown", e)
          0L
    val usable: os.Path => Long = p => Environment.getUsableSpace(p.toNIO)
    MirrorOptions(os.Path(folder(shardPath).toAbsolutePath), waitOnOpen = false, showBeforeLocal = serveFirst,
      minFreeBytes = floor, usableSpace = usable)

  /** A mirrored directory this JVM opened, or is opening: in use until its open fails, or the directory it opened is
    * closed (or collected)
    */
  private final class Use:
    @volatile private var pending = true
    @volatile private var opened = new WeakReference[Directory](null)

    def done(dir: Option[Directory]): Unit =
      dir.foreach(d => opened = new WeakReference(d))
      pending = false

    def inUse: Boolean = pending || Option(opened.get).exists(isOpen)

  /** Lucene's directories, `AspenDirectory` included, fail `getPendingDeletions` with `AlreadyClosedException` once
    * closed; anything else counts as open
    */
  private def isOpen(dir: Directory): Boolean =
    try
      dir.getPendingDeletions
      true
    catch
      case _: AlreadyClosedException => false
      case NonFatal(_) => true

  /** Mirrored directories opened in this JVM, by mirror folder */
  private val uses = new ConcurrentHashMap[Path, List[Use]]()

  private def key(folder: Path): Path = folder.toAbsolutePath.normalize

  /** Records a mirrored directory opening in `folder`, so `deleteLeftover` keeps the folder while it is open */
  def opening(folder: Path, opened: Future[Directory])(using ExecutionContext): Unit =
    val use = new Use
    // Drops the entries of folders whose mirrors are all closed, so the map holds only live folders
    uses.forEach((k, _) => uses.computeIfPresent(k, (_, us) => us.filter(_.inUse) match
      case Nil => null
      case live => live))
    uses.merge(key(folder), List(use), (a, b) => b ++ a)
    opened.onComplete:
      case Success(d) => use.done(Some(d))
      case _ => use.done(None)

  /** Whether a mirror in `folder` is open, or opening, in this JVM */
  def inUse(folder: Path): Boolean =
    Option(uses.get(key(folder))).exists(_.exists(_.inUse))

  /** Deletes trash in the background: one daemon thread, made as needed and dropped when idle. One thread, so two
    * sweeps of one trash folder never collide
    */
  private val trashman = new ThreadPoolExecutor(0, 1, 30, TimeUnit.SECONDS, new LinkedBlockingQueue[Runnable](), r =>
    val t = new Thread(r, "aspen-mirror-delete")
    t.setDaemon(true)
    t)

  /** Deletes the leftover mirror of a shard that opens without one (a node switched from hot to warm, a closed
    * index), best effort: never while a mirror in its folder is open in this JVM, nor once `wanted` answers false. Runs
    * in the shard's open, on the directory factory's own threads, so possibly after the shard was closed and its
    * `ShardLock` released: an open no longer wanted (`AspenPendingDirectory`'s flag: the shard closed or abandoned)
    * moves nothing, as a new copy of the shard may be opening a mirror in that folder. Does one rename: the folder
    * moves, atomically on its file system, into the trash folder under the shard's root data path, which a background
    * thread then empties (`sweepTrash`). A failure is logged at debug and left for the next open, or for
    * Elasticsearch's removal of the shard folder
    */
  def deleteLeftover(shardPath: ShardPath, wanted: () => Boolean = () => true): Unit =
    val leftover = folder(shardPath)
    val bin = trash(shardPath.getRootDataPath)
    try
      // Checked and moved under the folder's entry in `uses`, which `opening` also takes: a mirror registered while
      // the check runs waits for the move to end, so it never opens in a folder about to move
      uses.compute(key(leftover), (_, current) =>
        if !wanted() then
          log.debug(s"Keeping $leftover: the shard's open is no longer wanted")
        else if Option(current).exists(_.exists(_.inUse)) then
          log.debug(s"Keeping $leftover: its mirror is open on this node")
        else if Files.exists(leftover) then
          Files.createDirectories(bin)
          val id = shardPath.getShardId
          Files.move(leftover, bin.resolve(s"${id.getIndex.getUUID}-${id.id}-${UUID.randomUUID()}"),
            StandardCopyOption.ATOMIC_MOVE)
          log.info(s"Deleting the leftover Aspen mirror $leftover: this shard opens without a mirror")
        current)
    catch case NonFatal(e) => log.debug(s"Could not delete the leftover Aspen mirror $leftover", e)
    sweepTrash(Seq(shardPath.getRootDataPath))

  /** Empties the trash folders under `rootDataPaths` in the background, best effort: what a crash left there, and
    * what `deleteLeftover` moves there. Run at node start, and at each shard's open
    */
  def sweepTrash(rootDataPaths: Seq[Path]): Unit =
    try trashman.execute(() => rootDataPaths.foreach(p => deleteTrash(trash(p))))
    catch case NonFatal(e) => log.debug(s"Could not schedule the deletion of Aspen mirror trash", e)

  private def deleteTrash(bin: Path): Unit =
    try
      if Files.isDirectory(bin) then
        val listing = Files.list(bin)
        val entries =
          try listing.iterator.asScala.toList
          finally listing.close()
        entries.foreach(e => IOUtils.rm(e))
    catch case NonFatal(e) => log.debug(s"Could not delete Aspen mirror trash under $bin", e)
