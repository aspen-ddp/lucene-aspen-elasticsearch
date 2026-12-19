package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.lucene.store.{Directory, IOContext, IndexOutput, Lock, NoLockFactory}
import org.elasticsearch.index.store.{ByteSizeDirectory, ImmutableDirectoryException, Store}

import java.io.IOException
import java.nio.file.NoSuchFileException

/** An Aspen shard's directory as Elasticsearch's store sees it: it reports no bytes on the node's disk
  * (`estimateSizeInBytes`, which disk accounting and watermarks charge to the node), since the data is in Aspen, and
  * the index's full size as its data-set size. Store stats report both. Stage 5 adds a hot node's mirror bytes as local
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
  * @param aspen   the shard's `AspenDirectory`, possibly wrapped (tests wrap it), or the `AspenPendingDirectory`
  *                opening it
  * @param replica whether the shard is a search replica
  */
final class AspenShardDirectory(aspen: Directory, replica: Boolean = false) extends ByteSizeDirectory(aspen):
  override def estimateSizeInBytes(): Long = 0L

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
