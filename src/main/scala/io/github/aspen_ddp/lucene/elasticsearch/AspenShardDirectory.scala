package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.lucene.store.Directory
import org.elasticsearch.index.store.ByteSizeDirectory

import java.nio.file.NoSuchFileException

/** An Aspen shard's directory as Elasticsearch's store sees it: it reports no bytes on the node's disk
  * (`estimateSizeInBytes`, which disk accounting and watermarks charge to the node), since the data is in Aspen, and
  * the index's full size as its data-set size. Store stats report both. Stage 5 adds a hot node's mirror bytes as local
  *
  * @param aspen the shard's `AspenDirectory`, possibly wrapped (tests wrap it), or the `AspenPendingDirectory` opening
  *              it
  */
final class AspenShardDirectory(aspen: Directory) extends ByteSizeDirectory(aspen):
  override def estimateSizeInBytes(): Long = 0L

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
