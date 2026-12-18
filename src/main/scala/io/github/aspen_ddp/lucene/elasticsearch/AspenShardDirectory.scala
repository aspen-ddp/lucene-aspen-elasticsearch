package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.lucene.store.{Directory, Lock, NoLockFactory}
import org.elasticsearch.index.store.ByteSizeDirectory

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
  * of its own to keep out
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
