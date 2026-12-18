package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{LogCursor, LogPosition}
import org.elasticsearch.index.engine.IndexOperationBatch
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.index.translog.TranslogStats

import scala.collection.mutable

/** In-memory index of the retained log: the position, sequence number, primary term, size and generation of every
  * operation, in log order, and the trim markers. A batch record holds one entry per row with a sequence number, at
  * the record's position and the row's index; a single operation's row is -1. An operation or batch split across chunk
  * records is at its first chunk's position, and its size is that of all its chunks, shared out among a batch's rows.
  * Not thread-safe: `AspenTranslog` guards it with its state lock
  */
final class OpIndex:
  import OpIndex.*

  private val ops = new java.util.TreeMap[OpKey, Entry](Ordering[OpKey])
  private val trims = mutable.ArrayBuffer.empty[(TrimRecord, LogPosition)]
  private var totalBytes = 0L
  private var max = SequenceNumbers.NO_OPS_PERFORMED
  /** `opsAbove` answers by sequence number, kept up to date as ops are added and dropped on a trim. The callers ask
    * about one or two values at a time (the safe commit's local checkpoint, the last commit's), each changing only on
    * a flush
    */
  private val above = mutable.LinkedHashMap.empty[Long, Totals]
  /** Per generation, the bytes and highest sequence number of its retained operations, so the generation queries,
    * asked after every write request, cost the number of generations rather than of operations. Kept as ops are added,
    * rebuilt on a trim or a reassignment (each once per flush or open)
    */
  private val generations = new java.util.TreeMap[java.lang.Long, GenerationTotals]()

  /** Records the operation at `p` (to `last`, its last chunk's position, if it is split), row `row` of its record (-1
    * for a single operation), added `size` bytes long at `addedAt` (epoch milliseconds) in `generation`
    */
  def add(p: LogPosition, seqNo: Long, term: Long, size: Int, addedAt: Long = System.currentTimeMillis(),
          last: LogPosition = null, row: Int = -1, generation: Long = 0L): Unit =
    ops.put(OpKey(p, row), Entry(seqNo, term, size, addedAt, if last == null then p else last, generation))
    totalBytes += size
    max = math.max(max, seqNo)
    count(generation, seqNo, size)
    above.foreach: (from, totals) =>
      if seqNo > from then
        totals.count += 1
        totals.bytes += size

  /** Records the rows with a sequence number of the batch at `p` (to `last`), `size` bytes in all, shared out among
    * them. A batch without such rows records nothing
    */
  def addBatch(p: LogPosition, batch: IndexOperationBatch.TranslogRecord, size: Int,
               addedAt: Long = System.currentTimeMillis(), last: LogPosition = null, generation: Long = 0L): Unit =
    val rows = batchRows(batch)
    if rows.nonEmpty then
      val share = size / rows.size
      rows.zipWithIndex.foreach: (row, i) =>
        val rowSize = if i == 0 then share + size % rows.size else share
        add(p, batch.seqNo(row), batch.primaryTerm, rowSize, addedAt, last, row, generation)

  /** Records a trim marker found at `at` */
  def addTrim(t: TrimRecord, at: LogPosition): Unit = trims += ((t, at))

  /** The trim markers in log order, with their positions */
  def trimMarkers: Seq[(TrimRecord, LogPosition)] = trims.toSeq

  def opCount: Int = ops.size

  def bytes: Long = totalBytes

  /** Puts every retained operation in `generation`: on opening, the operations replayed from the log all belong to the
    * starting generation
    */
  def assignGeneration(generation: Long): Unit =
    ops.replaceAll((_, e) => e.copy(generation = generation))
    recount()

  /** The generation of the oldest retained operation with a sequence number at or above `seqNo`, `current` if none */
  def minGenerationForSeqNo(seqNo: Long, current: Long): Long =
    val it = generations.entrySet.iterator
    var found = current
    while found == current && it.hasNext do
      val entry = it.next()
      if entry.getValue.maxSeqNo >= seqNo then found = math.min(entry.getKey, current)
    found

  /** The bytes of the retained operations in generations from `generation` on */
  def bytesFromGeneration(generation: Long): Long =
    var total = 0L
    generations.tailMap(generation, true).values.forEach(t => total += t.bytes)
    total

  /** Under the caller's lock: adds an operation to its generation's totals */
  private def count(generation: Long, seqNo: Long, size: Int): Unit =
    val totals = generations.computeIfAbsent(generation, _ => GenerationTotals(0L, SequenceNumbers.NO_OPS_PERFORMED))
    totals.bytes += size
    totals.maxSeqNo = math.max(totals.maxSeqNo, seqNo)

  /** Rebuilds the per-generation totals from the retained operations */
  private def recount(): Unit =
    generations.clear()
    ops.values.forEach(e => count(e.generation, e.seqNo, e.size))

  /** The number and bytes of the operations with a sequence number above `seqNo` */
  def opsAbove(seqNo: Long): (Int, Long) =
    val totals = above.getOrElse(seqNo, {
      val t = Totals(0, 0L)
      ops.values.forEach: e =>
        if e.seqNo > seqNo then
          t.count += 1
          t.bytes += e.size
      if above.size >= CachedQueries then above.remove(above.head._1)
      above.put(seqNo, t)
      t
    })
    (totals.count, totals.bytes)

  /** The position of the first record, in log order, holding an operation with a sequence number above `seqNo`: every
    * operation before it is at or below `seqNo`
    */
  def firstPositionAbove(seqNo: Long): Option[LogPosition] =
    val it = ops.entrySet.iterator
    var found = Option.empty[LogPosition]
    while found.isEmpty && it.hasNext do
      val entry = it.next()
      if entry.getValue.seqNo > seqNo then found = Some(entry.getKey.p)
    found

  /** `p`, or the first position of the record whose chunks `p` falls inside of: a trim target that splits no record */
  def outsideOps(p: LogPosition): LogPosition =
    Option(ops.lowerEntry(OpKey(p, Int.MinValue))) match
      case Some(e) if Ordering[LogPosition].gteq(e.getValue.last, p) => e.getKey.p
      case _ => p

  /** Forgets the operations and trim markers before `p`, the log having been trimmed there */
  def trimmedBefore(p: LogPosition): Unit =
    val gone = ops.headMap(OpKey(p, Int.MinValue))
    gone.values.forEach(e => totalBytes -= e.size)
    gone.clear()
    trims.filterInPlace((_, at) => Ordering[LogPosition].gteq(at, p))
    max = SequenceNumbers.NO_OPS_PERFORMED
    ops.values.forEach(e => max = math.max(max, e.seqNo))
    above.clear()
    recount()

  /** The translog's stats: every retained operation, and as uncommitted those above `safeCommit`, the safe commit's
    * local checkpoint. The earliest age is that of the oldest operation, from when it was added or loaded
    */
  def stats(safeCommit: Long): TranslogStats =
    val (uncommittedOps, uncommittedBytes) = opsAbove(safeCommit)
    new TranslogStats(
      opCount,
      bytes,
      uncommittedOps,
      uncommittedBytes,
      oldestAddedAt.fold(0L)(t => math.max(0L, System.currentTimeMillis() - t)))

  /** The highest sequence number of the retained operations, `NO_OPS_PERFORMED` if there are none */
  def maxSeqNo: Long = max

  /** When the oldest retained operation was added (epoch milliseconds), if any */
  def oldestAddedAt: Option[Long] = Option(ops.firstEntry()).map(_.getValue.addedAt)

  /** The operations a snapshot of sequence numbers `from` to `to` (inclusive) yields, as `Translog`'s snapshots resolve
    * them: an operation a trim marker covers is dropped, then of the operations of one sequence number the one of the
    * highest primary term wins, and of those the later in the log.
    *
    * One pass over the operations from the end of the log back, with the trim markers sorted once: a marker applies to
    * the operations before its `appliesBefore`, so the markers active at an operation are those passed so far, kept as
    * a `Coverage`; going backwards, of one sequence number's operations the first seen of the highest term wins. That
    * is O((ops + markers) log markers), where checking every marker for every operation was O(ops × markers).
    *
    * Winners are resolved among the retained operations only. A marker covers only operations before it, so it is
    * trimmed only with all of them. But if a sequence number's higher-term copy comes before a stale lower-term copy in
    * the log (the translog takes operations in any order), a trim can take the higher-term copy and leave the stale
    * one, which then wins its sequence number. That sequence number is at or below `keepAbove` (the safe commit's local
    * checkpoint, or lower), as every operation before a trim's target is. It is harmless, as with `Translog`, which
    * drops whole generations alike: recovery and peers read only operations above the safe commit's local checkpoint
    * (the commit holds the rest), so no snapshot that matters ranges over it
    */
  def winners(from: Long, to: Long): Winners =
    val markers = trims.iterator.map(_._1).toArray.sortBy(_.appliesBefore)(using Ordering[LogPosition].reverse)
    val coverage = Coverage()
    var nextMarker = 0
    val best = mutable.HashMap.empty[Long, (OpKey, Long)]
    var dropped = 0
    ops.descendingMap.forEach: (k, e) =>
      while nextMarker < markers.length && Ordering[LogPosition].gt(markers(nextMarker).appliesBefore, k.p) do
        coverage.add(markers(nextMarker))
        nextMarker += 1
      if e.seqNo >= from && e.seqNo <= to then
        if coverage.covers(e) then
          dropped += 1
        else
          best.get(e.seqNo) match
            case Some((_, term)) if term >= e.term => dropped += 1
            case previous =>
              if previous.isDefined then dropped += 1
              best.put(e.seqNo, (k, e.term))
    val byPosition = best.iterator.map((seqNo, kt) => (kt._1, seqNo)).toArray.sortBy(_._1)
    Winners(byPosition.map(_._1).toIndexedSeq, byPosition.map(_._2).sorted.toIndexedSeq, dropped)

object OpIndex:
  /** An operation's place: its record's position and its row in the record, -1 for a single operation */
  final case class OpKey(p: LogPosition, row: Int)

  given Ordering[OpKey] = Ordering.by[OpKey, (LogPosition, Int)](k => (k.p, k.row))

  /** The rows of `batch` that hold an operation (indexed or no-op): preflight errors have no sequence number */
  def batchRows(batch: IndexOperationBatch.TranslogRecord): IndexedSeq[Int] =
    (0 until batch.rowStatuses.length)
      .filter(i => batch.rowStatus(i) != IndexOperationBatch.TranslogRecord.ROW_PREFLIGHT_ERROR)

  /** What loading found besides the operations and trim markers: the newest global-checkpoint record (its position and
    * value), the highest generation the global-checkpoint records carry (0 if none) and the last record's position
    */
  final case class Loaded(newestCheckpoint: Option[(LogPosition, Long)], maxGeneration: Long,
                          lastRecord: Option[LogPosition])

  /** Adds to `index` the operations and trim markers of the records `cursor` yields, from a position where no chunk set
    * is open, putting chunked records back together. A chunk set cut short by a broken writer is dropped
    * (`ChunkAssembler`, naming `source`). The operations are in generation 0 until `assignGeneration`. The caller
    * closes `cursor`
    */
  def load(index: OpIndex, cursor: LogCursor, source: String): Loaded =
    val assembler = ChunkAssembler(source)
    var newest = Option.empty[(LogPosition, Long)]
    var maxGeneration = 0L
    var last = Option.empty[LogPosition]
    cursor.foreach: (p, bytes) =>
      assembler.offer(p, bytes).foreach: whole =>
        whole.record match
          case OpRecord(op) => index.add(whole.first, op.seqNo, op.primaryTerm, whole.size, last = whole.last)
          case BatchRecord(batch) => index.addBatch(whole.first, batch, whole.size, last = whole.last)
          case trim: TrimRecord => index.addTrim(trim, p)
          case GlobalCheckpointRecord(gcp, _, generation) =>
            newest = Some((p, gcp))
            maxGeneration = math.max(maxGeneration, generation)
          case _: ChunkRecord => () // never whole: `ChunkAssembler` checks that a set holds an operation or batch
      last = Some(p)
    Loaded(newest, maxGeneration, last)

  /** An operation of the log, its last record at `last`. `addedAt` is when this process added or loaded it */
  final case class Entry(seqNo: Long, term: Long, size: Int, addedAt: Long, last: LogPosition, generation: Long)

  /** A snapshot's operations: their places in log order, their sequence numbers in order, and how many operations in
    * range lost to a duplicate or a trim marker
    */
  final case class Winners(positions: IndexedSeq[OpKey], seqNos: IndexedSeq[Long], dropped: Int)

  /** Trim markers, as one: whether any of them drops an operation of a term below its `belowTerm` and a sequence number
    * above its `aboveSeqNo` (their positions are for the caller to check). It keeps only the markers no other one
    * outdoes (one of a `belowTerm` at least as high and an `aboveSeqNo` at most as high): by `belowTerm`, their
    * `aboveSeqNo`s then rise with it, so the lowest `aboveSeqNo` of the markers above a term is the next one's
    */
  private final class Coverage:
    /** `belowTerm` to `aboveSeqNo`, both strictly increasing */
    private val frontier = new java.util.TreeMap[java.lang.Long, java.lang.Long]()

    def add(t: TrimRecord): Unit =
      val outdoneBy = frontier.ceilingEntry(t.belowTerm)
      if outdoneBy == null || outdoneBy.getValue > t.aboveSeqNo then
        val lower = frontier.headMap(t.belowTerm, true).descendingMap.values.iterator
        var more = true
        while more && lower.hasNext do
          if lower.next() >= t.aboveSeqNo then lower.remove() else more = false
        frontier.put(t.belowTerm, t.aboveSeqNo)

    def covers(e: Entry): Boolean =
      val next = frontier.higherEntry(e.term)
      next != null && e.seqNo > next.getValue

  private final case class Totals(var count: Int, var bytes: Long)

  private final case class GenerationTotals(var bytes: Long, var maxSeqNo: Long)

  private val CachedQueries = 4
