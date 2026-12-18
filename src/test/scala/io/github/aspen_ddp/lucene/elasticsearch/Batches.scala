package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.lucene.util.BytesRef
import org.elasticsearch.common.bytes.{BytesArray, BytesReference}
import org.elasticsearch.escf.EscfEncoder
import org.elasticsearch.index.engine.IndexOperationBatch.TranslogRecord
import org.elasticsearch.index.mapper.Uid
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.xcontent.XContentType

import scala.util.Using

/** Batch records as Elasticsearch's engine writes them (`IndexOperationBatch.toTranslogRecord`), built as its
  * `TranslogIndexBatchTests` builds them
  */
object Batches:
  EsLogging.ensure()

  /** A row: indexed (`Some(id)`, its source `{"n":<seqNo>}`), a no-op (`None`), or a preflight error (seqNo < 0) */
  final case class Row(seqNo: Long, id: Option[String])

  def indexed(seqNo: Long, id: String): Row = Row(seqNo, Some(id))
  def noOp(seqNo: Long): Row = Row(seqNo, None)
  val preflightError: Row = Row(SequenceNumbers.UNASSIGNED_SEQ_NO, None)

  /** The source of an indexed row of sequence number `seqNo` */
  def source(seqNo: Long): String = s"""{"n":$seqNo}"""

  /** A batch of `rows` at `term`, with `padding` bytes of filler in each indexed row's source */
  def batch(term: Long, rows: Row*): TranslogRecord = paddedBatch(term, 0, rows*)

  def paddedBatch(term: Long, padding: Int, rows: Row*): TranslogRecord =
    val n = rows.size
    val statuses = new Array[Byte](n)
    val seqNos = new Array[Long](n)
    val versions = new Array[Long](n)
    val timestamps = new Array[Long](n)
    val types = new Array[XContentType](n)
    val uids = new Array[BytesRef](n)
    val reasons = new Array[String](n)
    val sources = new java.util.ArrayList[BytesReference]()
    rows.zipWithIndex.foreach: (row, i) =>
      row match
        case Row(seqNo, Some(id)) =>
          statuses(i) = TranslogRecord.ROW_INDEXED
          seqNos(i) = seqNo
          versions(i) = 1L
          timestamps(i) = -1L
          types(i) = XContentType.JSON
          uids(i) = Uid.encodeId(id)
          val pad = if padding > 0 then s""","pad":"${"x" * padding}"""" else ""
          sources.add(BytesArray(s"""{"n":$seqNo$pad}"""))
        case Row(seqNo, None) if seqNo >= 0 =>
          statuses(i) = TranslogRecord.ROW_NO_OP
          seqNos(i) = seqNo
          reasons(i) = s"no-op $seqNo"
          sources.add(BytesArray("{}"))
        case _ =>
          statuses(i) = TranslogRecord.ROW_PREFLIGHT_ERROR
          seqNos(i) = SequenceNumbers.UNASSIGNED_SEQ_NO
          sources.add(BytesArray("{}"))
    val data = Using.resource(EscfEncoder.encode(sources, XContentType.JSON))(b => BytesArray(b.data().toBytesRef(), true))
    TranslogRecord(term, statuses, seqNos, versions, timestamps, types, uids, null,
      if reasons.exists(_ != null) then reasons else null, data)

  /** The canonical serialized form of `batch`, to compare batches (the record's arrays compare by reference) */
  def bytesOf(batch: TranslogRecord): Seq[Byte] =
    val out = org.elasticsearch.common.io.stream.BytesStreamOutput()
    batch.writeTo(out)
    BytesReference.toBytes(out.bytes()).toSeq
