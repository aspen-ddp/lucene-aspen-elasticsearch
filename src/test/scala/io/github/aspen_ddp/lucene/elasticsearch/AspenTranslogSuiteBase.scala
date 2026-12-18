package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenLogReader, DirectoryOptions, LogPosition}
import org.elasticsearch.common.bytes.BytesArray
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.mapper.Uid
import org.elasticsearch.index.translog.Translog

import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Try

/** Helpers of the suites that drive an `AspenTranslog` directly */
abstract class AspenTranslogSuiteBase extends AspenElasticsearchSuite:
  /** Names the directory's lease holder */
  def holder: String

  def opts: DirectoryOptions = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = holder)

  def open(index: io.github.aspen_ddp.lucene.AspenIndex): AspenDirectory =
    AspenDirectory.open(index, opts)(using executionContext)

  /** Runs `body` on a bootstrapped history's fixture and an open translog on it, checks that the scratch translog path
    * is still empty, then closes the translog, the fixture and the directory
    */
  def onTranslog[T](provider: AspenTranslogProvider = AspenTranslogProvider(), settings: Settings = Settings.EMPTY,
                    indexName: String = testName)(body: (TranslogFixture, AspenTranslog) => T): Future[T] =
    for
      index <- newIndex(indexName)
      res <- blockingly:
        val dir = open(index)
        val fixture = TranslogFixture(dir, provider, settings)
        try
          fixture.bootstrap()
          val translog = fixture.open()
          try
            val result = body(fixture, translog)
            assert(fixture.shard.translogFiles.isEmpty, "the translog wrote local files")
            result
          finally Try(translog.close())
        finally
          fixture.close()
          Try(dir.close())
    yield res

  /** An index operation of `id`, its source `source` */
  def op(id: String, seqNo: Long, term: Long = 1L, source: String = "{}"): Translog.Index =
    new Translog.Index(id, seqNo, term, 1L, new BytesArray(source), null, -1L)

  def idOf(op: Translog.Operation): String = Uid.decodeId(op.asInstanceOf[Translog.Index].uid)

  def sourceOf(op: Translog.Operation): String = op.asInstanceOf[Translog.Index].source.utf8ToString

  /** The records of the translog log, decoded, with their positions */
  def records(dir: AspenDirectory): Seq[(LogPosition, TranslogRecord)] =
    val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
    val cursor = reader.read(reader.start)
    try cursor.map((p, bytes) => (p, TranslogRecords.decode(bytes))).toVector
    finally cursor.close()

  /** The sequence numbers of the operations of the log, their chunks put together, in log order */
  def loggedSeqNos(dir: AspenDirectory): Seq[Long] =
    val assembler = ChunkAssembler("test")
    val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
    val cursor = reader.read(reader.start)
    try
      cursor.flatMap((p, bytes) => assembler.offer(p, bytes)).map(_.record).flatMap {
        case OpRecord(o) => Seq(o.seqNo)
        case BatchRecord(b) => OpIndex.batchRows(b).map(b.seqNo)
        case _ => Seq.empty
      }.toVector
    finally cursor.close()

  /** The operations of `snapshot`, closing it */
  def drain(snapshot: Translog.Snapshot): Vector[Translog.Operation] =
    try Iterator.continually(snapshot.next()).takeWhile(_ != null).toVector
    finally snapshot.close()
