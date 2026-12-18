package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.LogPosition
import org.elasticsearch.common.bytes.BytesReference
import org.elasticsearch.common.io.stream.{BytesStreamOutput, StreamInput}
import org.elasticsearch.index.engine.IndexOperationBatch
import org.elasticsearch.index.translog.{Translog, TranslogCorruptedException}

import java.io.IOException
import java.nio.ByteBuffer
import java.util.List as JList
import scala.collection.mutable
import scala.util.control.NonFatal

/** A record in a shard's translog AspenLog */
sealed trait TranslogRecord

/** A translog operation */
final case class OpRecord(op: Translog.Operation) extends TranslogRecord

/** A batch of index operations, as Elasticsearch writes a bulk sub-batch: one record whose rows each hold an operation
  * (indexed or no-op) or a preflight error, which has no sequence number
  */
final case class BatchRecord(batch: IndexOperationBatch.TranslogRecord) extends TranslogRecord

/** Operations of terms below `belowTerm` and with sequence numbers above `aboveSeqNo`, written before `appliesBefore`,
  * are trimmed
  */
final case class TrimRecord(belowTerm: Long, aboveSeqNo: Long, appliesBefore: LogPosition) extends TranslogRecord

/** The global checkpoint, as of `primaryTerm`, written while `generation` was the translog's current generation */
final case class GlobalCheckpointRecord(globalCheckpoint: Long, primaryTerm: Long, generation: Long)
    extends TranslogRecord

/** Chunk `index` (from 0) of the `count` (at least 2) chunks of an operation or batch too large for one log record.
  * The bytes of its chunks, concatenated in order, are its `OpRecord` or `BatchRecord` encoding
  */
final case class ChunkRecord(index: Int, count: Int, bytes: Array[Byte]) extends TranslogRecord

/** Record format: byte 0 is the version, byte 1 the type, then a stream body */
object TranslogRecords:
  val FormatVersion: Byte = 1

  private val TypeOp: Byte = 1
  private val TypeTrim: Byte = 2
  private val TypeGlobalCheckpoint: Byte = 3
  private val TypeChunk: Byte = 4
  private val TypeBatch: Byte = 5

  /** The most a chunk record adds to its bytes: version, type, and three variable-length ints */
  private val ChunkOverhead = 2 + 3 * 5

  /** The records that hold `whole`, an `OpRecord` or `BatchRecord` encoding: itself if it fits in `maxRecordBytes`,
    * else its chunk records, each at most `maxRecordBytes`
    */
  def split(whole: Array[Byte], maxRecordBytes: Int): Seq[Array[Byte]] =
    if whole.length <= maxRecordBytes then
      Seq(whole)
    else
      val room = maxRecordBytes - ChunkOverhead
      require(room > 0, s"maxRecordBytes ($maxRecordBytes) leaves no room for a chunk")
      val count = (whole.length + room - 1) / room
      (0 until count).map: i =>
        val from = i * room
        encode(ChunkRecord(i, count, java.util.Arrays.copyOfRange(whole, from, math.min(from + room, whole.length))))

  private def hasType(bytes: Array[Byte], t: Byte): Boolean =
    bytes.length >= 2 && bytes(0) == FormatVersion && bytes(1) == t

  /** Whether `bytes` has a header of this format version and a known type, from its header alone */
  def isKnownRecord(bytes: Array[Byte]): Boolean =
    bytes.length >= 2 && bytes(0) == FormatVersion && bytes(1) >= TypeOp && bytes(1) <= TypeBatch

  /** Whether `bytes` is an op record, from its header alone */
  def isOp(bytes: Array[Byte]): Boolean = hasType(bytes, TypeOp)

  /** Whether `bytes` is a batch record, from its header alone */
  def isBatch(bytes: Array[Byte]): Boolean = hasType(bytes, TypeBatch)

  /** Whether `bytes` is a chunk record, from its header alone */
  def isChunk(bytes: Array[Byte]): Boolean = hasType(bytes, TypeChunk)

  /** Whether `bytes` is a global-checkpoint record, from its header alone */
  def isGlobalCheckpoint(bytes: Array[Byte]): Boolean = hasType(bytes, TypeGlobalCheckpoint)

  def encode(r: TranslogRecord): Array[Byte] =
    val out = BytesStreamOutput()
    out.writeByte(FormatVersion)
    r match
      case OpRecord(op) =>
        out.writeByte(TypeOp)
        Translog.writeOperations(out, JList.of(op))
      case BatchRecord(batch) =>
        out.writeByte(TypeBatch)
        // Elasticsearch's own serialized form, led by its record type byte
        batch.writeTo(out)
      case TrimRecord(belowTerm, aboveSeqNo, appliesBefore) =>
        out.writeByte(TypeTrim)
        out.writeZLong(belowTerm)
        out.writeZLong(aboveSeqNo)
        out.writeVLong(appliesBefore.segment)
        out.writeVInt(appliesBefore.offset)
      case GlobalCheckpointRecord(globalCheckpoint, primaryTerm, generation) =>
        out.writeByte(TypeGlobalCheckpoint)
        out.writeZLong(globalCheckpoint)
        out.writeZLong(primaryTerm)
        out.writeVLong(generation)
      case ChunkRecord(index, count, bytes) =>
        out.writeByte(TypeChunk)
        out.writeVInt(index)
        out.writeVInt(count)
        out.writeByteArray(bytes)
    BytesReference.toBytes(out.bytes())

  /** @throws IOException for malformed bytes: too short, an unknown version or type, a body cut short or followed by
    *                     trailing bytes, an op record holding other than one operation (or failing its checksum), a
    *                     batch record not holding a batch, or a chunk's index or count out of range
    */
  def decode(bytes: Array[Byte]): TranslogRecord =
    if bytes.length < 2 then
      throw IOException(s"translog record too short: ${bytes.length} bytes")
    if bytes(0) != FormatVersion then
      throw IOException(s"unknown translog record version ${bytes(0)}")
    val in = BytesReference.fromByteBuffer(ByteBuffer.wrap(bytes, 2, bytes.length - 2)).streamInput()
    val record =
      try decodeBody(bytes(1), in)
      catch
        case e: IOException => throw e
        // Elasticsearch's readers fail a cut-short or mangled record with TranslogCorruptedException or a runtime
        // exception: malformed input, as any other here
        case NonFatal(e) => throw IOException(s"malformed translog record of type ${bytes(1)}", e)
    if in.available() > 0 then
      throw IOException(s"translog record of type ${bytes(1)} has ${in.available()} trailing bytes")
    record

  private def decodeBody(recordType: Byte, in: StreamInput): TranslogRecord =
    recordType match
      case TypeOp =>
        val ops = Translog.readOperations(in, "aspen")
        if ops.size() != 1 then
          throw IOException(s"translog op record holds ${ops.size()} operations")
        OpRecord(ops.get(0))
      case TypeBatch =>
        Translog.readRecordBody(in) match
          case batch: IndexOperationBatch.TranslogRecord => BatchRecord(batch)
          case other => throw IOException(s"translog batch record holds a ${other.getClass.getSimpleName}")
      case TypeTrim =>
        val belowTerm = in.readZLong()
        val aboveSeqNo = in.readZLong()
        val segment = in.readVLong()
        val offset = in.readVInt()
        TrimRecord(belowTerm, aboveSeqNo, LogPosition(segment, offset))
      case TypeGlobalCheckpoint =>
        GlobalCheckpointRecord(in.readZLong(), in.readZLong(), in.readVLong())
      case TypeChunk =>
        val index = in.readVInt()
        val count = in.readVInt()
        if count < 2 || index < 0 || index >= count then
          throw IOException(s"translog chunk record $index of $count is out of range")
        ChunkRecord(index, count, in.readByteArray())
      case t =>
        throw IOException(s"unknown translog record type $t")

  /** The index and count of a chunk record, from its header alone, without copying its bytes
    * @throws IOException if they are malformed or out of range, as `decode` would
    */
  def chunkHeader(bytes: Array[Byte]): (Int, Int) =
    if !isChunk(bytes) then
      throw IOException("not a translog chunk record")
    val in = BytesReference.fromByteBuffer(ByteBuffer.wrap(bytes, 2, bytes.length - 2)).streamInput()
    val index = in.readVInt()
    val count = in.readVInt()
    if count < 2 || index < 0 || index >= count then
      throw IOException(s"translog chunk record $index of $count is out of range")
    (index, count)

  /** The location of the record at `p`, `size` bytes, written in `generation`: the position packed into
    * `translogLocation`, segment in the high 32 bits and offset in the low 32, so locations order as positions do
    * within a generation, and generations only grow
    * @throws IOException if the segment is above `Int.MaxValue`, which no real log reaches
    */
  def location(generation: Long, p: LogPosition, size: Int): Translog.Location =
    if p.segment < 0 || p.segment > Int.MaxValue then
      throw IOException(s"translog log segment ${p.segment} does not fit a location")
    Translog.Location(generation, (p.segment << 32) | (p.offset.toLong & 0xffffffffL), size)

  def position(l: Translog.Location): LogPosition =
    LogPosition(l.translogLocation >>> 32, (l.translogLocation & 0xffffffffL).toInt)

/** A whole record read from the log: one record, or an operation's or batch's chunk set as its encoding, from `first`
  * to `last`, `size` bytes as stored
  */
final case class Assembled(first: LogPosition, last: LogPosition, bytes: Array[Byte], size: Int):
  def record: TranslogRecord = TranslogRecords.decode(bytes)

/** Puts an operation's or batch's chunk records back together, fed a log's records in order from a position where no
  * chunk set is open (a whole record's first position, or a record that is not a chunk). A chunk set cut short is
  * dropped: it is followed by the end of the log, or by a record that is not a chunk or a set's first chunk. Any other
  * chunk out of place fails `TranslogCorruptedException` naming `source`.
  *
  * A set cut short is what a writer leaves when it breaks between the batches holding a record's chunks: no sync
  * covered the record and its sequence numbers were never persisted, so dropping it loses nothing acknowledged. A
  * reload cannot tell that from a writer bug that cut a set short while it went on writing (the chunks of one record
  * are enqueued contiguously under one lock, so this should never happen): the log records nothing that would. Both
  * are read the same way, as the broken writer's case, rather than failing every later reload of the shard on a set no
  * one can repair
  */
final class ChunkAssembler(source: String):
  private val parts = mutable.ArrayBuffer.empty[Array[Byte]]
  private var first: LogPosition = null
  private var count = 0
  private var next = 0
  private var size = 0
  /** The open set's parts are kept: it was wanted when its first chunk came */
  private var keeping = false

  /** The whole record that the record `bytes` at `p` completes, if it completes one. A chunk set whose first position
    * `wanted` refuses is checked chunk by chunk but neither kept nor put together, and completes nothing
    */
  def offer(p: LogPosition, bytes: Array[Byte], wanted: LogPosition => Boolean = _ => true): Option[Assembled] =
    if !TranslogRecords.isChunk(bytes) then
      reset()
      Some(Assembled(p, p, bytes, bytes.length))
    else
      val (index, chunkCount) = TranslogRecords.chunkHeader(bytes)
      if index == 0 then
        reset()
        first = p
        count = chunkCount
        keeping = wanted(p)
      else if first == null || index != next || chunkCount != count then
        throw new TranslogCorruptedException(source, s"chunk $index of $chunkCount at $p does not continue a chunk set")
      if keeping then
        TranslogRecords.decode(bytes) match
          case chunk: ChunkRecord => parts += chunk.bytes
          case other => throw new IllegalStateException(s"not a chunk: $other") // isChunk checked the type
      next += 1
      size += bytes.length
      if index < count - 1 then
        None
      else
        val done =
          if keeping then
            val whole = new Array[Byte](parts.iterator.map(_.length).sum)
            parts.foldLeft(0)((at, part) => { System.arraycopy(part, 0, whole, at, part.length); at + part.length })
            if !TranslogRecords.isOp(whole) && !TranslogRecords.isBatch(whole) then
              throw new TranslogCorruptedException(source, s"the chunk set at $first does not hold an operation")
            Some(Assembled(first, p, whole, size))
          else
            None
        reset()
        done

  private def reset(): Unit =
    parts.clear()
    first = null
    count = 0
    next = 0
    size = 0
    keeping = false
