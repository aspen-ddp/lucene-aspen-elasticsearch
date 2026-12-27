package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenLog, LogCursor, LogOptions, LogPosition}
import org.apache.lucene.store.AlreadyClosedException
import org.apache.lucene.util.LongsRef
import org.elasticsearch.common.unit.ByteSizeValue
import org.elasticsearch.env.Environment
import org.elasticsearch.index.engine.{EngineConfig, IndexOperationBatch}
import org.elasticsearch.index.translog.{EngineTranslog, Translog, TranslogDeletionPolicy, TranslogStats}

import java.io.IOException
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.function.{Consumer, LongSupplier}
import scala.collection.mutable
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** The translog of a shard whose store is in Aspen: Elasticsearch's `EngineTranslog` over one `AspenLog` named
  * `translog` in the shard's `AspenDirectory`, whose history id is the translog UUID. It keeps no local files. Its
  * semantics follow `Translog`'s; see "The plugin" in docs/superpowers/specs/2026-12-18-translog-design.md, and the
  * OpenSearch port's design, which this class follows except where that section says otherwise.
  *
  * '''Binding.''' The `AspenLog` is created here, which touches nothing in Aspen. The log binds, and the `OpIndex` of
  * its retained operations is loaded by one scan, on the first call that needs them: by then the engine's `IndexWriter`
  * holds `write.lock`. The newest global-checkpoint record, which gives the last synced global checkpoint and the
  * starting generation, is read here through `AspenLogReader`, so the engine's constructor, which asks for both before
  * it opens its writer, never binds the log early.
  *
  * '''Adding and syncing.''' `add` joins the log's next batch and returns the location at once. A sync enqueues a
  * `GlobalCheckpointRecord` after the records it covers and waits until that record is durable; batches commit in
  * order, so every earlier record is durable too. When a record becomes durable, its sequence numbers (a batch's rows
  * together) go to the engine's persisted-sequence-number consumer, and a global-checkpoint record becomes the last
  * synced global checkpoint.
  *
  * '''Generations.''' A counter of this translog's own, carried by every global-checkpoint record. It starts one above
  * the newest record's, and every operation replayed from the log belongs to that starting generation. `rollGeneration`
  * increments it and syncs, so the sync's record covers everything added before the roll and records the new
  * generation, and a reopened translog starts above it. A location carries the generation it was written in, and its
  * position packed into `translogLocation`; both grow, so locations order as the log does, across reopens too.
  *
  * '''Batches.''' An `IndexOperationBatch.TranslogRecord` is one record, as Elasticsearch writes it, chunked like an
  * operation when oversized. The `OpIndex` holds one entry per row with a sequence number, at the record's position
  * and the row's index; `readOperation` reads a row back and snapshots yield every row as an operation.
  *
  * '''Oversized records.''' The engine adds an operation to the translog only after indexing it into Lucene, so
  * refusing one would leave a gap in the sequence numbers that holds the checkpoints back. A record over the log's
  * `maxRecordBytes` is split into `ChunkRecord`s instead, enqueued under `state` so that they are contiguous, one
  * `enqueue` call each. The chunks may commit in separate batches, and a writer that breaks between them leaves a set
  * cut short, which `ChunkAssembler` drops on reading. The record is at its first chunk's position, as large as all its
  * chunks, and processed as durable at its last. Trimming never cuts inside it (`OpIndex.outsideOps`).
  *
  * '''Snapshots and trim markers.''' A snapshot takes its winning operations from the `OpIndex` under `state`, then
  * reads the log from the first of them, lazily and with no lock held. While open it registers its first position,
  * which trimming respects. `trimOperations` appends a `TrimRecord` whose `appliesBefore` sorts after every record
  * before it and not after the marker itself, and waits for it.
  *
  * '''Retention.''' Trimming frees the log before the first operation above the safe commit's local checkpoint, or up
  * to the log's end if there is none, but never past the first position of an open snapshot. If that passes the last
  * durable global-checkpoint record, the trim first waits for a record after it to be durable (one in flight, else a
  * re-appended copy), so the log always holds a durable one for the provider to find in the tail. The `OpIndex` drops
  * what is trimmed before the log is trimmed, so no snapshot opened meanwhile reads it.
  *
  * '''Locks.''' Two, always taken in this order:
  *  - `completion`: serializes the processing of durable records, so that the consumer sees them in log order and a
  *    record's processing ends only once every record before it has been processed. The consumer (the engine's
  *    `LocalCheckpointTracker`) is called under it, never under `state`.
  *  - `state`: guards every mutable field below. `add` enqueues under it, so the order of `pending` is the order of the
  *    positions the log hands out. It is held only for in-memory work, except for the one scan that loads the
  *    `OpIndex`. The only calls into Elasticsearch under it read the primary term and global checkpoint suppliers,
  *    plain reads of volatile fields in `IndexShard` and `ReplicationTracker`.
  * Log futures run their callbacks on the global execution context, never inline under `state`.
  *
  * '''Failure.''' A failed batch breaks the log, and a sync that times out is treated alike: the cause becomes the
  * tragic exception, thrown as is by the call that met it, and the translog is no longer open; every later call
  * throws `AlreadyClosedException` with it as the cause, and the engine fails the shard, as with `Translog`; but
  * `ensureSynced` throws an `IOException` for a write not known to be durable, so that it is not acknowledged. A failed
  * or timed-out trim of the log does not break it (the records stay), but is thrown to the engine.
  *
  * @param readWindowBytes how many bytes of the most recently added records are kept for `readOperation`
  */
final class AspenTranslog(directory: AspenDirectory, config: EngineConfig, translogUUID: String,
                          deletionPolicy: TranslogDeletionPolicy, globalCheckpoint: LongSupplier,
                          primaryTerm: LongSupplier, persisted: Consumer[LongsRef], logOptions: LogOptions,
                          readWindowBytes: Long) extends EngineTranslog:
  import AspenTranslog.*

  /** Runs the log futures' callbacks: never inline, as one registered on a completed future under `state` would take
    * `completion` after `state`
    */
  private given ExecutionContext = ExecutionContext.global

  private val shardId = config.getShardId
  private val source = AspenTranslogProvider.source(shardId)
  private val waitLimit = directory.options.ioTimeout * 4
  private val log = new AspenLog(directory, AspenTranslogProvider.LogName, translogUUID, logOptions)

  private val completion = new Object
  private val state = new Object

  private val newest = AspenTranslogProvider.newestCheckpoint(directory, translogUUID, source)
  @volatile private var lastSyncedGlobalCheckpoint: Long = newest.globalCheckpoint
  @volatile private var tragic: Exception = null
  @volatile private var closed = false

  // Guarded by `state`
  /** The current generation */
  private var generation: Long = newest.generation + 1
  /** The generation of the last global-checkpoint record enqueued, or the starting generation */
  private var recordedGeneration: Long = generation
  /** Loaded on first need; see `loaded` */
  private var opIndex: OpIndex = null
  /** The most recently added records by position, whole, at most `readWindowBytes` of them */
  private val window = new java.util.TreeMap[LogPosition, Array[Byte]](Ordering[LogPosition])
  private var windowBytes = 0L
  /** Records enqueued and not yet processed as durable, in log order */
  private val pending = new java.util.ArrayDeque[Pending]()
  /** The position of the last record written (its last chunk's), packed as a location's `translogLocation`: the next
    * record's sorts after it. Set to the log's last record when the index is loaded
    */
  private var lastWrite: Long = 0L
  /** The last record of an operation or batch this translog added */
  private var lastOp: Option[LogPosition] = None
  /** The last record processed as durable */
  private var durableThrough: Option[LogPosition] = None
  /** The last global-checkpoint record processed as durable */
  private var syncedThrough: Option[LogPosition] = None
  /** The newest global-checkpoint record enqueued and not yet durable, with its value and durable future */
  private var openSync: Option[(LogPosition, Long, Future[Unit])] = None
  /** Completes once the last record enqueued is processed as durable */
  private var lastEnqueued: Future[Unit] = Future.unit
  /** The safe commit's local checkpoint the last trim kept the operations above, unless a snapshot held it back */
  private var trimmedAbove: Option[Long] = None
  /** The first position of each open snapshot */
  private val openSnapshots = mutable.HashMap.empty[Snapshot, LogPosition]

  // --- adding

  /** As `Translog.add`: an operation of a term newer than the current one is refused */
  override def add(operation: Translog.Operation): Translog.Location =
    val bytes = TranslogRecords.encode(OpRecord(operation))
    checkTerm(operation.primaryTerm, current =>
      s"Operation term is newer than the current term; current term[$current], operation term[$operation]")
    addRecord(Encoded(Array(operation.seqNo), bytes, TranslogRecords.split(bytes, logOptions.maxRecordBytes),
      (index, p, last, size, g) => index.add(p, operation.seqNo, operation.primaryTerm, size, last = last,
        generation = g)))

  /** As `Translog.add(TranslogRecord)`: the batch is one record, its location covering all of it. A batch of a term
    * newer than the current one is refused
    */
  override def add(batch: IndexOperationBatch.TranslogRecord): Translog.Location =
    val bytes = TranslogRecords.encode(BatchRecord(batch))
    checkTerm(batch.primaryTerm, current =>
      s"Batch term is newer than the current term; current term[$current], batch term[${batch.primaryTerm}]")
    val seqNos = OpIndex.batchRows(batch).map(batch.seqNo).toArray
    addRecord(Encoded(seqNos, bytes, TranslogRecords.split(bytes, logOptions.maxRecordBytes),
      (index, p, last, size, g) => index.addBatch(p, batch, size, last = last, generation = g)))

  private def checkTerm(term: Long, message: Long => String): Unit =
    val current = primaryTerm.getAsLong
    if term > current then throw new IllegalArgumentException(message(current))

  /** Enqueues `e`'s records, contiguous, records them in the `OpIndex` and the read window, and gives the location */
  private def addRecord(e: Encoded): Translog.Location =
    ensureOpen()
    state.synchronized:
      val index = loaded()
      val (p, last, logged) = enqueueAll(e.records)
      e.record(index, p, last, e.size, generation)
      remember(p, e.bytes)
      pending.add(Pending(last, e.seqNos, None))
      lastOp = Some(last)
      lastWrite = pack(last)
      lastEnqueued = afterDurable(last, logged)
      try TranslogRecords.location(generation, p, e.size)
      catch case NonFatal(ex) => throw broken(ex)

  /** Under `state`: joins `bytes` to the log's batches. Any failure breaks: the records are within the size limit */
  private def enqueue(bytes: Array[Byte]): (LogPosition, Future[Unit]) =
    val (p, _, logged) = enqueueAll(Seq(bytes))
    (p, logged)

  /** Under `state`: enqueues `records`, contiguous, one call each; gives the first and last positions and the last
    * one's durable future, which, as batches commit in order, completes once all of them are durable
    */
  private def enqueueAll(records: Seq[Array[Byte]]): (LogPosition, LogPosition, Future[Unit]) =
    try
      val enqueued = records.map(r => log.enqueue(Seq(r)))
      (enqueued.head._1.head, enqueued.last._1.head, enqueued.last._2)
    catch case NonFatal(e) => throw broken(e)

  /** Under `state`: keeps `bytes` in the read window, dropping the oldest records past `readWindowBytes` */
  private def remember(p: LogPosition, bytes: Array[Byte]): Unit =
    if bytes.length <= readWindowBytes then
      window.put(p, bytes)
      windowBytes += bytes.length
      while windowBytes > readWindowBytes do
        windowBytes -= window.pollFirstEntry().getValue.length

  /** Completes once the record at `p` is durable and processed. A failure breaks the translog, whether of the batch
    * or of the processing: records drained and not reported would leave the persisted checkpoint behind for good
    */
  private def afterDurable(p: LogPosition, logged: Future[Unit]): Future[Unit] =
    logged.transform:
      case Success(_) =>
        Try(processDurable(p)) match
          case Failure(e) => Failure(broken(e))
          case done => done
      case Failure(e) => Failure(broken(e))

  /** The log commits in order, so every record up to `p` is durable: reports them, in order */
  private def processDurable(p: LogPosition): Unit = completion.synchronized:
    val durable = state.synchronized:
      val out = Vector.newBuilder[Pending]
      while !pending.isEmpty && Ordering[LogPosition].lteq(pending.peekFirst().position, p) do
        out += pending.pollFirst()
      out.result()
    durable.foreach: record =>
      // Only ever raised: a trim's re-appended copy carries the newest value known, but a record in flight may still
      // land after a newer one is processed
      record.globalCheckpoint.foreach(gcp => lastSyncedGlobalCheckpoint = math.max(lastSyncedGlobalCheckpoint, gcp))
      if record.seqNos.nonEmpty then persisted.accept(new LongsRef(record.seqNos, 0, record.seqNos.length))
    state.synchronized:
      durableThrough = Some(maxOf(durableThrough, p))
      durable.filter(_.globalCheckpoint.isDefined).lastOption.foreach: r =>
        syncedThrough = Some(maxOf(syncedThrough, r.position))
      if openSync.exists((q, _, _) => Ordering[LogPosition].lteq(q, p)) then openSync = None

  // --- syncing

  /** As `Translog.ensureSynced`: syncs unless a durable global-checkpoint record already follows `location`'s position
    * and the last synced global checkpoint is at least `globalCheckpointToPersist`. A location from an earlier
    * translog on the history syncs through its position. True if this call synced.
    *
    * On a translog that broke or was closed, what counts is whether the write at `location` is durable, never how the
    * translog ended: the engine takes `AlreadyClosedException` for "everything was synced as it closed", and
    * acknowledges the writes waiting. `close` alone does not make that true. An engine that fails closes its translog
    * with operations still running, and one can add its record after the last one `close` waits for; and that wait can
    * be interrupted. So a write not known to be durable fails with an `IOException`, though its batch may still commit.
    * A durable one succeeds, or gets the `AlreadyClosedException` if only `globalCheckpointToPersist` was not
    * persisted, as does a sync of nothing but a global checkpoint: no write depends on it
    */
  override def ensureSynced(location: Translog.Location, globalCheckpointToPersist: Long): Boolean =
    val p = TranslogRecords.position(location)
    try syncThrough(p, globalCheckpointToPersist)
    catch
      case e: AlreadyClosedException =>
        val durable = location == Translog.Location.EMPTY ||
          state.synchronized(durableThrough.exists(Ordering[LogPosition].gteq(_, p)))
        if !durable then
          throw new IOException(s"The translog of $shardId ended before location $location was known to be synced",
            Option(tragic).getOrElse(e))
        else if lastSyncedGlobalCheckpoint < globalCheckpointToPersist then
          throw e
        else
          false

  private def syncThrough(p: LogPosition, globalCheckpointToPersist: Long): Boolean =
    ensureOpen()
    val waitFor = state.synchronized:
      loaded()
      // A location at the durable checkpoint record itself (a reopened translog's last write) is that record
      val covered = syncedThrough.exists(s => Ordering[LogPosition].gteq(s, p))
      if covered && lastSyncedGlobalCheckpoint >= globalCheckpointToPersist then
        None
      else
        openSync match
          case Some((q, value, f)) if Ordering[LogPosition].gt(q, p) && value >= globalCheckpointToPersist => Some(f)
          case _ => Some(enqueueSync(globalCheckpoint.getAsLong))
    waitFor.foreach(f => await(f, s"syncing translog location $p"))
    waitFor.isDefined

  /** As `Translog.sync`: does nothing once the translog is closed */
  override def sync(): Unit =
    if tragic == null && !closed then syncAll()

  /** Makes every record added, the current global checkpoint and the current generation durable, unless they already
    * are
    */
  private def syncAll(): Unit =
    val gcp = globalCheckpoint.getAsLong
    val waitFor = state.synchronized:
      loaded()
      if !unsyncedLocked(gcp) then
        None
      else
        openSync match
          case Some((q, value, f))
            if value == gcp && recordedGeneration == generation && lastOp.forall(Ordering[LogPosition].gt(q, _)) =>
            Some(f)
          case _ => Some(enqueueSync(gcp))
    waitFor.foreach(f => await(f, "syncing the translog"))

  /** Under `state`: enqueues a global-checkpoint record of `gcp` in the current generation; its future completes once
    * it is processed as durable
    */
  private def enqueueSync(gcp: Long): Future[Unit] =
    val record = GlobalCheckpointRecord(gcp, primaryTerm.getAsLong, generation)
    val (p, logged) = enqueue(TranslogRecords.encode(record))
    pending.add(Pending(p, Array.emptyLongArray, Some(gcp)))
    recordedGeneration = generation
    val done = afterDurable(p, logged)
    openSync = Some((p, gcp, done))
    lastEnqueued = done
    done

  /** Under `state`: something was added after the last durable global-checkpoint record, `gcp` differs from it, or the
    * generation rolled since the last record
    */
  private def unsyncedLocked(gcp: Long): Boolean =
    lastOp.exists(p => syncedThrough.forall(s => Ordering[LogPosition].lt(s, p))) ||
      gcp != lastSyncedGlobalCheckpoint || recordedGeneration != generation

  override def syncNeeded(): Boolean =
    val gcp = globalCheckpoint.getAsLong
    state.synchronized:
      loaded()
      unsyncedLocked(gcp)

  /** Waits for `f`, for as long as the log's own blocking calls. A timeout breaks the translog if `breaks` */
  private def await(f: Future[Unit], what: String, breaks: Boolean = true): Unit =
    try Await.result(f, waitLimit)
    catch
      case e: TimeoutException =>
        val timedOut = new IOException(s"Timed out after $waitLimit $what", e)
        throw (if breaks then broken(timedOut) else timedOut)

  override def getLastSyncedGlobalCheckpoint: Long = lastSyncedGlobalCheckpoint

  // --- reading

  /** As `Translog.readOperation`: the operation at `location`, or row `rowIndex` of the batch there, which must be an
    * indexed row; a batch read with a negative `rowIndex` fails. Null once trimmed
    */
  override def readOperation(location: Translog.Location, rowIndex: Int): Translog.Operation =
    ensureOpen()
    val p = TranslogRecords.position(location)
    val (inWindow, durable) = state.synchronized:
      val bytes = Option(window.get(p))
      val durable = if durableThrough.exists(Ordering[LogPosition].gteq(_, p)) then Future.unit else lastEnqueued
      (bytes, durable)
    val bytes = inWindow.orElse:
      // A record not yet durable is not readable. Waiting past the limit breaks the translog, as a sync does: the
      // batch holding it has outlasted the log's own failure detection, so the log is as good as broken
      await(durable, s"waiting for translog location $p")
      readRetained(p)
    bytes.map(TranslogRecords.decode) match
      case Some(OpRecord(op)) => op
      case Some(BatchRecord(batch)) =>
        if rowIndex < 0 then
          throw new IOException("Record at location is a batch; provide a rowIndex to read a single row")
        batch.getIndexOp(rowIndex)
      case _ => null

  /** The record at `p`, its chunks put together, unless the log was trimmed past it. A trim racing the read makes it
    * fail: if `p` is then before the start, it is gone (as a trimmed location is, for a realtime get to fall back to
    * Lucene), else the failure stands
    */
  private def readRetained(p: LogPosition): Option[Array[Byte]] =
    def trimmed = Ordering[LogPosition].lt(p, log.start)
    if trimmed then
      None
    else
      try Some(readWhole(p))
      catch case e: IOException if trimmed => None

  /** The record at `p`, its chunks put together */
  private def readWhole(p: LogPosition): Array[Byte] =
    val cursor = log.read(p)
    try
      val assembler = ChunkAssembler(source)
      cursor.flatMap((q, bytes) => assembler.offer(q, bytes)).nextOption().filter(_.first == p).map(_.bytes)
        .getOrElse(throw new IOException(s"No whole record at position $p of the translog of $shardId"))
    finally cursor.close()

  override def getLastWriteLocation: Translog.Location = state.synchronized:
    loaded()
    new Translog.Location(generation, lastWrite, Int.MaxValue)

  override def getMaxSeqNo: Long = state.synchronized(loaded().maxSeqNo)

  override def stats(): TranslogStats =
    val safeCommit = deletionPolicy.getLocalCheckpointOfSafeCommit
    state.synchronized(loaded().stats(safeCommit))

  override def getTranslogUUID: String = translogUUID

  override def getDeletionPolicy: TranslogDeletionPolicy = deletionPolicy

  override def isOpen: Boolean = tragic == null && !closed

  override def getTragicException: Exception = tragic

  /** The space of the file store holding the shard's path, where `Translog` measures its own directory: the engine
    * bounds its flush threshold by it
    */
  override def totalDiskSpace(): ByteSizeValue =
    ByteSizeValue.ofBytes(Environment.getFileStore(config.getTranslogConfig.getTranslogPath.getParent).getTotalSpace)

  // --- generations

  override def currentFileGeneration(): Long = state.synchronized(generation)

  override def getGeneration: Translog.TranslogGeneration =
    new Translog.TranslogGeneration(translogUUID, currentFileGeneration())

  override def getMinGenerationForSeqNo(seqNo: Long): Translog.TranslogGeneration =
    val min = state.synchronized(loaded().minGenerationForSeqNo(seqNo, generation))
    new Translog.TranslogGeneration(translogUUID, min)

  override def sizeInBytesByMinGen(minGeneration: Long): Long =
    state.synchronized(loaded().bytesFromGeneration(minGeneration))

  /** As `Translog`'s: the current generation's operations exceed `index.translog.generation_threshold_size` */
  override def shouldRollGeneration(): Boolean =
    val threshold = config.getIndexSettings.getGenerationThresholdSize.getBytes
    state.synchronized(loaded().bytesFromGeneration(generation)) > threshold

  /** As `Translog.rollGeneration`, which syncs and then starts the next generation: starts the next generation, then
    * syncs, so that one global-checkpoint record both covers everything added before the roll and records the new
    * generation. Nothing is left to sync after it, as after `Translog`'s
    */
  override def rollGeneration(): Unit =
    ensureOpen()
    state.synchronized { generation += 1 }
    syncAll()

  // --- snapshots and trim markers

  /** As `Translog.trimOperations`: operations of terms below `belowTerm` and above `aboveSeqNo`, added before now, are
    * dropped from every later read. Appends a `TrimRecord` saying so and waits until it is durable
    */
  override def trimOperations(belowTerm: Long, aboveSeqNo: Long): Unit =
    ensureOpen()
    val term = primaryTerm.getAsLong
    if term < belowTerm then
      throw new IllegalArgumentException("Trimming the translog can only be done for terms lower than the current " +
        s"one. Trim requested for term [ $belowTerm ] , current is [ $term ]")
    val done = state.synchronized:
      val index = loaded()
      // Sorts after the last record added (or, after a load, the last record) and not after the marker
      val trim = TrimRecord(belowTerm, aboveSeqNo, unpack(lastWrite + 1))
      val (p, logged) = enqueue(TranslogRecords.encode(trim))
      index.addTrim(trim, p)
      pending.add(Pending(p, Array.emptyLongArray, None))
      lastEnqueued = afterDurable(p, logged)
      lastEnqueued
    await(done, s"trimming operations below term $belowTerm above seqNo $aboveSeqNo")

  /** As `Translog.newSnapshot`: a snapshot of the winning operations of sequence numbers `from` to `to`, a batch's
    * rows each as an operation, registered while open
    */
  override def newSnapshot(from: Long, to: Long): Translog.Snapshot =
    // Assertions, as in Translog.newSnapshot: the callers' arguments, never input read from the log
    assert(from <= to, s"from_seq_no [$from] > to_seq_no [$to]")
    assert(from >= 0, s"from_seq_no must be non-negative [$from]")
    ensureOpen()
    state.synchronized:
      val winners = loaded().winners(from, to)
      val last = winners.positions.lastOption
      val durable =
        if last.forall(l => durableThrough.exists(Ordering[LogPosition].gteq(_, l.p))) then Future.unit
        else lastEnqueued
      val snapshot = new Snapshot(winners, durable)
      winners.positions.headOption.foreach(first => openSnapshots.put(snapshot, first.p))
      snapshot

  /** The first position an open snapshot still reads, if any: the log is never trimmed past it */
  private[elasticsearch] def oldestSnapshotPosition: Option[LogPosition] = state.synchronized:
    openSnapshots.valuesIterator.minOption

  /** Reads the winners' records from the log in order, once every one of them is durable. It holds no lock while
    * reading. `close` releases its registration and its cursor
    */
  private final class Snapshot(winners: OpIndex.Winners, durable: Future[Unit]) extends Translog.Snapshot:
    private var cursor: LogCursor = null
    private val assembler = ChunkAssembler(source)
    private var nextIndex = 0
    /** The last record read, at its position: a batch's rows follow one another */
    private var current: (LogPosition, TranslogRecord) = null
    private val closedOnce = new AtomicBoolean(false)

    override def totalOperations(): Int = winners.positions.size

    override def skippedOperations(): Int = winners.dropped

    override def next(): Translog.Operation =
      if nextIndex >= winners.positions.size then
        null
      else
        if cursor == null then
          await(durable, "waiting for the positions of a translog snapshot")
          cursor = log.read(winners.positions.head.p)
        val wanted = winners.positions(nextIndex)
        if current == null || current._1 != wanted.p then current = (wanted.p, readRecord(wanted.p))
        val op = (current._2, wanted.row) match
          case (OpRecord(o), -1) => o
          case (BatchRecord(batch), row) if row >= 0 => rowOperation(batch, row)
          case (other, row) =>
            throw new IOException(s"Expected an operation at ${wanted.p} row $row of the translog of $shardId: $other")
        nextIndex += 1
        if nextIndex == winners.positions.size then closeCursor()
        op

    /** Reads on to the whole record at `wanted` */
    private def readRecord(wanted: LogPosition): TranslogRecord =
      var found: TranslogRecord = null
      while found == null do
        if !cursor.hasNext then
          throw new IOException(s"The translog of $shardId ended before position $wanted")
        val (p, bytes) = cursor.next()
        // A chunk set before the wanted position is a loser's: it is checked but not put together
        assembler.offer(p, bytes, Ordering[LogPosition].gteq(_, wanted)).foreach: whole =>
          if whole.first == wanted then
            found = whole.record
          else if Ordering[LogPosition].gt(whole.first, wanted) then
            throw new IOException(s"Position $wanted of the translog of $shardId is gone")
      found

    override def close(): Unit =
      if closedOnce.compareAndSet(false, true) then
        try closeCursor()
        finally state.synchronized(openSnapshots.remove(this))

    private def closeCursor(): Unit =
      if cursor != null then
        cursor.close()
        cursor = null

  // --- retention: by the safe commit's local checkpoint; not by size or age

  /** Trims the log by the deletion policy, as the class describes; does nothing once the translog is closed */
  override def trimUnreferencedReaders(): Unit =
    if tragic == null && !closed then
      val keepAbove = deletionPolicy.getLocalCheckpointOfSafeCommit
      val planned = state.synchronized:
        if trimmedAbove.contains(keepAbove) then None else planTrim(keepAbove)
      planned.foreach: plan =>
        plan.checkpointed.foreach(f => await(f, "a global-checkpoint record before a trim"))
        await(log.trimBefore(plan.target), s"trimming the translog before ${plan.target}", breaks = false)
        if !plan.heldBack then state.synchronized { trimmedAbove = Some(plan.keepAbove) }

  /** Under `state`: where to trim to keep the operations above `keepAbove`. Drops what goes from the `OpIndex` and the
    * read window. If the trim passes the last durable global-checkpoint record, the trim waits first for one after the
    * target: the record in flight, if any, else a re-appended copy. `None` if nothing goes
    */
  private def planTrim(keepAbove: Long): Option[Trim] =
    val index = loaded()
    val end = log.end
    // Capped by the end, the position after the last durable record: a trim never passes records still in flight. The
    // end may fall between the batches of a record's chunks, hence `outsideOps`. A capped trim still records
    // `keepAbove` in `trimmedAbove`, so later calls with the same value skip, though records then in flight at or below
    // it, now durable, could go too. That only keeps more than retention needs, never less, and only until the safe
    // commit next moves, when the trim after it takes them
    val wanted = index.outsideOps(index.firstPositionAbove(keepAbove).fold(end)(Ordering[LogPosition].min(_, end)))
    val oldestSnapshot = openSnapshots.valuesIterator.minOption
    val heldBack = oldestSnapshot.exists(Ordering[LogPosition].lt(_, wanted))
    val target = if heldBack then oldestSnapshot.get else wanted
    if Ordering[LogPosition].lteq(target, log.start) then
      if !heldBack then trimmedAbove = Some(keepAbove)
      None
    else
      index.trimmedBefore(target)
      val gone = window.headMap(target)
      gone.values.forEach(bytes => windowBytes -= bytes.length)
      gone.clear()
      // The trim may commit before a batch in flight: unless a durable global-checkpoint record stays, it waits for
      // the one in flight after the target, or re-appends one
      val checkpointed =
        if syncedThrough.exists(Ordering[LogPosition].gteq(_, target)) then
          None
        else
          val inFlight = openSync.collect { case (q, _, f) if Ordering[LogPosition].gteq(q, target) => f }
          // The newest value known: a sync record before the target may be durable and not yet processed
          val newestValue =
            openSync.fold(lastSyncedGlobalCheckpoint)((_, gcp, _) => math.max(gcp, lastSyncedGlobalCheckpoint))
          Some(inFlight.getOrElse(enqueueSync(newestValue)))
      Some(Trim(target, keepAbove, heldBack, checkpointed))

  /** Syncs what was added before this call, then refuses every later call. Unlike `Translog.close` it does not keep
    * operations out meanwhile: one added during the sync is not covered by it, which `ensureSynced` tells its writer.
    * Crash-only: nothing else is released, and batches in flight complete or fail on their own
    */
  override def close(): Unit =
    if !closed then
      try
        val bound = state.synchronized(opIndex != null)
        if tragic == null && bound then syncAll()
      finally closed = true

  // --- state

  /** Under `state`: the `OpIndex`, loaded by scanning the retained log on first use. The scan also finds the newest
    * global-checkpoint record and generation, newer than those read at construction if a fenced writer appended one
    * in between. A chunk set cut short by a broken writer is dropped (`ChunkAssembler`). Every operation loaded
    * belongs to the starting generation
    */
  private def loaded(): OpIndex =
    if opIndex == null then
      val index = new OpIndex
      val cursor = log.read(log.start)
      val found =
        try OpIndex.load(index, cursor, source)
        finally cursor.close()
      found.newestCheckpoint.foreach: (p, gcp) =>
        if syncedThrough.forall(Ordering[LogPosition].lt(_, p)) then
          syncedThrough = Some(p)
          lastSyncedGlobalCheckpoint = gcp
      found.lastRecord.foreach(p => durableThrough = Some(maxOf(durableThrough, p)))
      if found.maxGeneration >= generation then
        generation = found.maxGeneration + 1
        recordedGeneration = generation
      index.assignGeneration(generation)
      found.lastRecord.foreach(p => lastWrite = pack(p))
      opIndex = index
    opIndex

  /** Throws once the translog is closed, or the log has broken */
  private def ensureOpen(): Unit =
    val t = tragic
    if t != null then
      throw new AlreadyClosedException(s"The translog of $shardId is closed by a tragic event", t)
    if closed then
      throw new AlreadyClosedException(s"The translog of $shardId is already closed")

  /** Records `e` as the tragic exception unless one is already recorded, and returns the one to throw */
  private def broken(e: Throwable): Exception = state.synchronized:
    if tragic == null then
      tragic = e match
        case ex: Exception => ex
        case other => new IOException(s"The translog of $shardId failed", other)
    e match
      case ex: Exception => ex
      case _ => tragic

object AspenTranslog:
  /** A record to add: its encoding `bytes`, the `records` holding it (itself, or its chunks), the sequence numbers it
    * persists, and how it goes in the `OpIndex` given its first and last positions, size and generation
    */
  private final case class Encoded(seqNos: Array[Long], bytes: Array[Byte], records: Seq[Array[Byte]],
                                   record: (OpIndex, LogPosition, LogPosition, Int, Long) => Unit):
    val size: Int = records.iterator.map(_.length).sum

  /** A record enqueued and not yet processed as durable: an operation's or a batch's sequence numbers, a global
    * checkpoint, or neither (a trim marker)
    */
  private final case class Pending(position: LogPosition, seqNos: Array[Long], globalCheckpoint: Option[Long])

  /** A trim to `target`, keeping the operations above `keepAbove` unless `heldBack` by a snapshot, once
    * `checkpointed`, a global-checkpoint record after the target (in flight or re-appended), is durable
    */
  private final case class Trim(target: LogPosition, keepAbove: Long, heldBack: Boolean,
                                checkpointed: Option[Future[Unit]])

  /** A row of a batch as an operation, as `TranslogSnapshot` yields it */
  private def rowOperation(batch: IndexOperationBatch.TranslogRecord, row: Int): Translog.Operation =
    batch.rowStatus(row) match
      case IndexOperationBatch.TranslogRecord.ROW_INDEXED => batch.getIndexOp(row)
      case IndexOperationBatch.TranslogRecord.ROW_NO_OP =>
        new Translog.NoOp(batch.seqNo(row), batch.primaryTerm, batch.noOpReasons()(row))
      case status => throw new IOException(s"row [$row] of a batch has no operation (status [$status])")

  /** A position packed as a location's `translogLocation`: segment high, offset low */
  private def pack(p: LogPosition): Long = (p.segment << 32) | (p.offset.toLong & 0xffffffffL)

  private def unpack(packed: Long): LogPosition = LogPosition(packed >>> 32, (packed & 0xffffffffL).toInt)

  private def maxOf(current: Option[LogPosition], p: LogPosition): LogPosition =
    current.fold(p)(Ordering[LogPosition].max(_, p))
