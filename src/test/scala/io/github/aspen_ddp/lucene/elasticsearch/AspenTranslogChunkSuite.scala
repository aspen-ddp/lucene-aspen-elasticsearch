package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenLog, AspenLogReader, LogOptions}
import org.elasticsearch.index.translog.Translog

import scala.concurrent.Await
import scala.concurrent.duration.*

/** Operations and batches larger than the log's record limit, split across chunk records */
class AspenTranslogChunkSuite extends AspenTranslogSuiteBase:
  override def holder: String = "translog-chunk"

  private val logOptions = LogOptions(maxRecordBytes = 4096)

  private def chunked(readWindowBytes: Long = 16L * 1024 * 1024): AspenTranslogProvider =
    AspenTranslogProvider(logOptions, readWindowBytes)

  /** A source of about `kib` KiB, naming `id` */
  private def bigSource(id: String, kib: Int = 20): String = s"""{"id":"$id","f":"${id.take(1) * (kib * 1024)}"}"""

  private def bigOp(id: String, seqNo: Long, kib: Int = 20): Translog.Index =
    op(id, seqNo, source = bigSource(id, kib))

  private def chunkCount(dir: AspenDirectory): Int = records(dir).count(_._2.isInstanceOf[ChunkRecord])

  atest("an oversized operation is added, read, snapshotted, counted and synced as one operation"):
    def check(readWindowBytes: Long, indexName: String) =
      onTranslog(chunked(readWindowBytes), indexName = indexName): (fixture, translog) =>
        translog.add(op("small-0", 0))
        val big = translog.add(bigOp("big-1", 1))
        val last = translog.add(op("small-2", 2))
        translog.ensureSynced(last, -1) shouldBe true
        fixture.persisted.sorted shouldBe Seq(0L, 1L, 2L)
        assert(chunkCount(fixture.dir) > 4, "the operation was not chunked")
        val read = translog.readOperation(big, -1)
        read.seqNo shouldBe 1
        sourceOf(read) shouldBe bigSource("big-1")
        val snapshot = drain(translog.newSnapshot(1, 1))
        snapshot.map(_.seqNo) shouldBe Vector(1L)
        sourceOf(snapshot.head) shouldBe bigSource("big-1")
        translog.stats().estimatedNumberOfOperations shouldBe 3
        translog.ensureSynced(big, -1) shouldBe false
    for
      _ <- check(16L * 1024 * 1024, "window")
      res <- check(0, "aspen")
    yield res

  atest("oversized operations interleaved with small ones from several threads read back intact"):
    onTranslog(chunked()): (fixture, translog) =>
      val threads = (0 until 4).map: t =>
        new Thread(() =>
          (0 until 6).foreach: i =>
            val seqNo = t * 6L + i
            if i % 2 == 0 then translog.add(bigOp(s"big-$t-$i", seqNo, 5 + i))
            else translog.add(op(s"small-$t-$i", seqNo)))
      threads.foreach(_.start())
      threads.foreach(_.join(60000))
      translog.sync()
      fixture.persisted.sorted shouldBe (0L to 23L)
      val got = drain(translog.newSnapshot(0, 23)).sortBy(_.seqNo)
      got.map(_.seqNo) shouldBe (0L to 23L)
      got.foreach: o =>
        val id = idOf(o)
        if id.startsWith("big") then sourceOf(o) shouldBe bigSource(id, 5 + id.last.asDigit)
        else sourceOf(o) shouldBe "{}"
      // Each chunk follows the one before it in the log
      val raw = records(fixture.dir).map(_._2)
      raw.zip(raw.drop(1)).foreach:
        case (before, ChunkRecord(i, n, _)) if i > 0 =>
          before match
            case ChunkRecord(j, m, _) => (j, m) shouldBe (i - 1, n)
            case other => fail(s"chunk $i of $n follows $other")
        case _ => ()
      succeed

  atest("a reopened translog replays an oversized operation"):
    onTranslog(chunked()): (fixture, translog) =>
      translog.add(op("small-0", 0))
      translog.add(bigOp("big-1", 1))
      translog.add(op("small-2", 2))
      translog.close()
      val reopened = fixture.open()
      try
        val seen = drain(reopened.newSnapshot(0, Long.MaxValue))
        seen.map(_.seqNo) shouldBe Vector(0L, 1L, 2L)
        sourceOf(seen(1)) shouldBe bigSource("big-1")
        reopened.stats().estimatedNumberOfOperations shouldBe 3
      finally reopened.close()

  atest("an incomplete chunk set left by a broken writer is ignored, also once a later writer appends after it"):
    onTranslog(chunked()): (fixture, translog) =>
      translog.add(op("small-0", 0))
      translog.add(op("small-1", 1))
      translog.close()
      // A writer that broke between the batches holding an operation's chunks
      val log = new AspenLog(fixture.dir, AspenTranslogProvider.LogName, fixture.translogUUID, logOptions)
      val chunks = TranslogRecords.split(TranslogRecords.encode(OpRecord(bigOp("big-2", 2))), 4096)
      chunks.init.foreach(c => Await.result(log.append(c), 30.seconds))
      def replay(expected: Seq[Long]): Unit =
        val reopened = fixture.open()
        try
          drain(reopened.newSnapshot(0, Long.MaxValue)).map(_.seqNo) shouldBe expected
          if expected.size == 2 then
            reopened.add(op("small-2", 2))
            reopened.sync()
        finally reopened.close()
      replay(Seq(0L, 1L))
      // The next writer appended after the cut-short set: still no error
      replay(Seq(0L, 1L, 2L))
      succeed

  atest("the last synced global checkpoint is found past oversized operations"):
    onTranslog(chunked(readWindowBytes = 0)): (fixture, translog) =>
      translog.add(bigOp("big-0", 0))
      fixture.globalCheckpoint.set(0)
      translog.sync()
      // Durable, with no global-checkpoint record after it: the tail walk reads back through its chunks
      val location = translog.add(bigOp("big-1", 1))
      translog.readOperation(location, -1).seqNo shouldBe 1
      // Each chunk's frame (up to the 4096-byte record limit, plus its header) is longer than what a 4096-byte segment
      // holds after its own header, so every chunk but the last runs into the next segment, and the last segment in
      // which a record starts, where the walk begins, starts with the last chunk: in the middle of its set
      val reader = AspenLogReader.open(fixture.dir, AspenTranslogProvider.LogName).get
      val walkStart = (reader.end.segment to reader.start.segment by -1).iterator.flatMap(reader.firstRecordIn).next()
      TranslogRecords.decode(reader.readAt(walkStart)) match
        case ChunkRecord(index, count, _) => assert(index > 0 && index == count - 1, s"chunk $index of $count")
        case other => fail(s"the tail walk starts at $other, not a chunk in the middle of its set")
      fixture.provider.readGlobalCheckpoint(fixture.shard.context, translog.getTranslogUUID) shouldBe 0

  atest("a trim past an oversized operation frees all of its chunks"):
    onTranslog(chunked()): (fixture, translog) =>
      translog.add(op("small-0", 0))
      translog.add(bigOp("big-1", 1))
      fixture.globalCheckpoint.set(1)
      translog.sync()
      fixture.deletionPolicy.setLocalCheckpointOfSafeCommit(1)
      translog.add(op("small-2", 2))
      translog.add(bigOp("big-3", 3))
      translog.sync()
      translog.trimUnreferencedReaders()
      records(fixture.dir).map(_._2).collectFirst { case c: ChunkRecord => c.index } shouldBe Some(0)
      loggedSeqNos(fixture.dir) shouldBe Seq(2L, 3L)
      val snapshot = drain(translog.newSnapshot(2, 3))
      snapshot.map(_.seqNo) shouldBe Vector(2L, 3L)
      sourceOf(snapshot(1)) shouldBe bigSource("big-3")
      translog.stats().estimatedNumberOfOperations shouldBe 2

  atest("Review Focus 2: an oversized batch is chunked, replayed whole, and every row reads back"):
    import Batches.{indexed, noOp}
    onTranslog(chunked(readWindowBytes = 0)): (fixture, translog) =>
      val rows = Seq(indexed(0, "a"), indexed(1, "b"), noOp(2), indexed(3, "d"), indexed(4, "e"))
      val batch = Batches.paddedBatch(1, 3000, rows*)
      val location = translog.add(batch)
      translog.ensureSynced(location, -1) shouldBe true
      assert(chunkCount(fixture.dir) > 1, "the batch was not chunked")
      fixture.persisted.sorted shouldBe (0L to 4L)
      Seq(0 -> "a", 1 -> "b", 3 -> "d", 4 -> "e").foreach: (row, id) =>
        val read = translog.readOperation(location, row)
        idOf(read) shouldBe id
        read.seqNo shouldBe row.toLong
      translog.close()
      val reopened = fixture.open()
      try
        val replayed = drain(reopened.newSnapshot(0, Long.MaxValue))
        replayed.map(_.seqNo) shouldBe Vector(0L, 1L, 2L, 3L, 4L)
        replayed(2) shouldBe a[Translog.NoOp]
        replayed.filterNot(_.isInstanceOf[Translog.NoOp]).map(idOf) shouldBe Vector("a", "b", "d", "e")
        reopened.getMaxSeqNo shouldBe 4
      finally reopened.close()
