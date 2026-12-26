package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.lucene.store.{Directory, FilterDirectory, IOContext, IndexOutput, Lock, NoLockFactory}
import org.elasticsearch.index.store.{ByteSizeDirectory, ImmutableDirectoryException, NoHardLinksDirectory, Store}

import java.io.IOException
import java.nio.file.NoSuchFileException
import scala.util.Try

/** An Aspen shard's directory as Elasticsearch's store sees it: its bytes on the node's disk (`estimateSizeInBytes`,
  * which store stats, disk accounting and watermarks charge to the node) are its mirror's on a hot node, none on a warm
  * one, since the data is in Aspen; its data-set size is the index's full size. Store stats report both
  *
  * A search replica's directory answers `write.lock` with a lock of its own that guards nothing (Lucene's
  * `NoLockFactory`), never reaching Aspen: a replica never fences its primary. Elasticsearch asks for it where it opens
  * an engine of its own choosing on any copy: a closed index's `NoOpEngine` (a `ReadOnlyEngine` that takes `write.lock`
  * to keep writers out, on a replica too). Through Aspen the replica's lock, at no token, would be refused while the
  * primary holds the index at a higher term, failing the closed replica; a replica never writes, so there is no writer
  * of its own to keep out.
  *
  * That lock is safe only because a replica's directory also refuses every write (`createOutput`,
  * `createTempOutput`, `rename`, `deleteFile`) with an `IOException` naming the search replica: lucene-aspen fences
  * writes only through a held `write.lock`, so without the refusal an `IndexWriter` (or a store operation such as
  * `bootstrapNewHistory`, `trimUnsafeCommits` or `markStoreCorrupted`) on a replica could change the primary's live
  * index. Before, Aspen refused such a writer at `write.lock`; now the directory does at its first write. A corruption
  * marker is refused with Elasticsearch's `ImmutableDirectoryException`, so the corruption a replica found is what
  * gets reported (see `createOutput`)
  *
  * It is a `NoHardLinksDirectory`: a shrink copies the source shards' files into it, where Elasticsearch would
  * otherwise try to hard-link them in the file system.
  *
  * @param aspen   the shard's `AspenDirectory`, possibly wrapped (tests wrap it), or the `AspenPendingDirectory`
  *                opening it
  * @param replica whether the shard is a search replica
  */
final class AspenShardDirectory(aspen: Directory, replica: Boolean = false) extends ByteSizeDirectory(aspen)
    with NoHardLinksDirectory:
  /** The bytes of a hot shard's mirror on the node's disk (`AspenDirectory.localBytes`, a running total that counts
    * downloads in flight), under the test plugin's wrappers: 0 for a remote shard, while the open is pending (stats run
    * on management threads, which must not wait on Aspen) or after it failed, and for any other directory. Cheap, and
    * never throws
    */
  override def estimateSizeInBytes(): Long =
    def localBytes(d: Directory): Long =
      Try(FilterDirectory.unwrap(d) match
        case dir: AspenDirectory => dir.localBytes
        case _ => 0L).getOrElse(0L)
    in match
      case p: AspenPendingDirectory => if p.isOpen then localBytes(p.directory) else 0L
      case other => localBytes(other)

  override def obtainLock(name: String): Lock =
    if replica && name == AspenDirectory.WriteLock then
      NoLockFactory.INSTANCE.obtainLock(this, name)
    else
      super.obtainLock(name)

  private def refuseOnReplica(what: String): Unit =
    if replica then
      throw new IOException(s"$what refused: a search replica's directory never writes to its primary's Aspen index")

  /** On a replica, refused; a corruption marker (`Store.markStoreCorrupted`'s) with Elasticsearch's
    * `ImmutableDirectoryException`, which `markStoreCorrupted` expects of a directory that cannot write: it logs it at
    * debug, the corruption suppressed in it, rather than at warn as a failure to mark the store, which would report the
    * refusal in place of the corruption. The engine's failure still reports the corruption itself
    */
  override def createOutput(name: String, context: IOContext): IndexOutput =
    if replica && name.startsWith(Store.CORRUPTED_MARKER_NAME_PREFIX) then
      throw new ImmutableDirectoryException(s"createOutput($name) refused: a search replica does not mark its " +
        "primary's Aspen index corrupted; the primary's own engine reads the same files")
    refuseOnReplica(s"createOutput($name)")
    super.createOutput(name, context)

  override def createTempOutput(prefix: String, suffix: String, context: IOContext): IndexOutput =
    refuseOnReplica(s"createTempOutput($prefix, $suffix)")
    super.createTempOutput(prefix, suffix, context)

  override def rename(source: String, dest: String): Unit =
    refuseOnReplica(s"rename($source, $dest)")
    super.rename(source, dest)

  override def deleteFile(name: String): Unit =
    refuseOnReplica(s"deleteFile($name)")
    super.deleteFile(name)

  /** The sum of the shard's file lengths; a file deleted meanwhile counts for nothing. 0 while the directory's open is
    * pending: stats run on management threads, which must not wait on Aspen
    */
  override def estimateDataSetSizeInBytes(): Long =
    in match
      case p: AspenPendingDirectory if !p.isOpen => 0L
      case _ => dataSetSize()

  private def dataSetSize(): Long =
    in.listAll().iterator.map: name =>
      try in.fileLength(name)
      catch case _: NoSuchFileException | _: java.io.FileNotFoundException => 0L
    .sum
