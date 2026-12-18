package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.LogPosition
import io.github.aspen_ddp.lucene.elasticsearch.OpIndex.OpKey
import org.elasticsearch.index.seqno.SequenceNumbers
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable
import scala.util.Random

class OpIndexSuite extends AnyFunSuite with Matchers:
  private final case class Op(p: LogPosition, seqNo: Long, term: Long)

  /** `OpIndex.winners` against the direct reading of `Translog`'s rules: drops what a marker covers, then of each
    * sequence number keeps the highest term, the later in the log on a tie
    */
  private def reference(ops: Seq[Op], trims: Seq[TrimRecord], from: Long, to: Long): OpIndex.Winners =
    val best = mutable.HashMap.empty[Long, Op]
    var dropped = 0
    ops.filter(o => o.seqNo >= from && o.seqNo <= to).foreach: o =>
      val covered = trims.exists: t =>
        o.term < t.belowTerm && o.seqNo > t.aboveSeqNo && Ordering[LogPosition].lt(o.p, t.appliesBefore)
      if covered then
        dropped += 1
      else
        best.get(o.seqNo) match
          case Some(b) if b.term > o.term => dropped += 1
          case previous =>
            if previous.isDefined then dropped += 1
            best.put(o.seqNo, o)
    val winners = best.values.toSeq.sortBy(_.p)
    OpIndex.Winners(winners.map(o => OpKey(o.p, -1)).toIndexedSeq, winners.map(_.seqNo).sorted.toIndexedSeq, dropped)

  private def indexOf(ops: Seq[Op], trims: Seq[(TrimRecord, LogPosition)]): OpIndex =
    val index = new OpIndex
    ops.foreach(o => index.add(o.p, o.seqNo, o.term, 10))
    trims.foreach((t, at) => index.addTrim(t, at))
    index

  test("winners: a marker drops older terms above its seqNo before it; the highest term, then the later, wins"):
    val ops = Seq(Op(LogPosition(1, 0), 0, 1), Op(LogPosition(1, 10), 1, 1), Op(LogPosition(1, 20), 2, 1),
      Op(LogPosition(1, 40), 2, 2), Op(LogPosition(1, 50), 1, 2), Op(LogPosition(1, 60), 1, 2),
      Op(LogPosition(1, 70), 3, 1))
    // Drops term-1 ops above seqNo 0 before position (1, 30): seqNos 1 and 2 at (1, 10) and (1, 20)
    val trims = Seq((TrimRecord(2, 0, LogPosition(1, 30)), LogPosition(1, 30)))
    val winners = indexOf(ops, trims).winners(0, 10)
    winners.positions.map(_.p) shouldBe Seq(LogPosition(1, 0), LogPosition(1, 40), LogPosition(1, 60), LogPosition(1, 70))
    winners.seqNos shouldBe Seq(0L, 1L, 2L, 3L)
    winners.dropped shouldBe 3
    winners shouldBe reference(ops, trims.map(_._1), 0, 10)

  test("winners matches the direct reading of the rules on random histories"):
    val random = new Random(20261213L)
    (0 until 500).foreach: round =>
      var offset = 0
      val ops = Seq.fill(random.nextInt(60)):
        offset += 1 + random.nextInt(20)
        Op(LogPosition(offset / 100, offset % 100), random.nextInt(25).toLong, 1L + random.nextInt(4))
      val trims = Seq.fill(random.nextInt(8)):
        val before = random.nextInt(offset + 2)
        val appliesBefore = LogPosition(before / 100, before % 100)
        val t = TrimRecord(1L + random.nextInt(5), random.nextInt(27).toLong - 1, appliesBefore)
        (t, t.appliesBefore)
      val from = random.nextInt(25).toLong
      val to = from + random.nextInt(25)
      withClue(s"round $round, from $from to $to, ops $ops, trims $trims: "):
        indexOf(ops, trims).winners(from, to) shouldBe reference(ops, trims.map(_._1), from, to)

  test("Review Focus 3: a batch indexes its rows with sequence numbers only"):
    val index = new OpIndex
    val p = LogPosition(1, 0)
    index.addBatch(p, Batches.batch(2L, Batches.indexed(10, "a"), Batches.noOp(11), Batches.preflightError), 30)
    index.opCount shouldBe 2
    index.maxSeqNo shouldBe 11L
    index.bytes shouldBe 30L
    index.winners(0, 100).positions shouldBe Seq(OpKey(p, 0), OpKey(p, 1))
    index.winners(0, 100).seqNos shouldBe Seq(10L, 11L)

  test("minGenerationForSeqNo and bytesFromGeneration follow generations"):
    val index = new OpIndex
    index.add(LogPosition(1, 0), 0, 1, 10, generation = 1)
    index.add(LogPosition(1, 10), 1, 1, 20, generation = 2)
    index.add(LogPosition(1, 30), 2, 1, 40, generation = 3)
    index.minGenerationForSeqNo(0, 3) shouldBe 1L
    index.minGenerationForSeqNo(1, 3) shouldBe 2L
    index.minGenerationForSeqNo(2, 3) shouldBe 3L
    index.minGenerationForSeqNo(3, 4) shouldBe 4L
    index.bytesFromGeneration(1) shouldBe 70L
    index.bytesFromGeneration(2) shouldBe 60L
    index.bytesFromGeneration(4) shouldBe 0L
    index.trimmedBefore(LogPosition(1, 10))
    index.minGenerationForSeqNo(0, 3) shouldBe 2L

  test("the starting generation is one above the highest recorded"):
    val records = Seq(
      OpRecord(org.elasticsearch.index.translog.Translog.NoOp(0L, 1L, "a")),
      GlobalCheckpointRecord(0L, 1L, 3L),
      OpRecord(org.elasticsearch.index.translog.Translog.NoOp(1L, 1L, "b")),
      GlobalCheckpointRecord(1L, 1L, 5L),
      GlobalCheckpointRecord(1L, 1L, 4L)).map(TranslogRecords.encode)
    val cursor = new io.github.aspen_ddp.lucene.LogCursor:
      private val it = records.zipWithIndex.iterator.map((b, i) => (LogPosition(1, i * 100), b))
      def hasNext: Boolean = it.hasNext
      def next(): (LogPosition, Array[Byte]) = it.next()
      def close(): Unit = ()
    val index = new OpIndex
    val loaded = OpIndex.load(index, cursor, "test")
    loaded.maxGeneration shouldBe 5L
    index.assignGeneration(loaded.maxGeneration + 1)
    index.minGenerationForSeqNo(0, 7) shouldBe 6L
    index.bytesFromGeneration(6) shouldBe index.bytes

  test("the generation queries match a direct reading through adds, trims and reassignment"):
    val random = new Random(7)
    (0 until 50).foreach: _ =>
      val index = new OpIndex
      // (position offset, seqNo, size, generation) of every retained operation
      var ops = Vector.empty[(Int, Long, Int, Long)]
      var generation = 1L
      var offset = 0
      def check(): Unit =
        (0L to 60L).foreach: seqNo =>
          val expected = ops.filter(_._2 >= seqNo).map(_._4).minOption.fold(generation)(math.min(_, generation))
          index.minGenerationForSeqNo(seqNo, generation) shouldBe expected
        (0L to generation + 1).foreach: from =>
          index.bytesFromGeneration(from) shouldBe ops.filter(_._4 >= from).map(_._3.toLong).sum
      (0 until 40).foreach: _ =>
        random.nextInt(10) match
          case 0 => generation += 1
          case 1 if ops.nonEmpty =>
            val at = ops(random.nextInt(ops.size))._1
            index.trimmedBefore(LogPosition(1, at))
            ops = ops.filter(_._1 >= at)
          case 2 =>
            generation += 1
            index.assignGeneration(generation)
            ops = ops.map(o => o.copy(_4 = generation))
          case _ =>
            val op = (offset, random.nextLong(50), 1 + random.nextInt(100), generation)
            index.add(LogPosition(1, op._1), op._2, 1, op._3, generation = op._4)
            ops = ops :+ op
            offset += 200
        check()

  test("the generation queries cost does not grow with the number of operations"):
    // `IndexShard.afterWriteOperation` asks them several times after every write request, under the translog's lock
    val index = new OpIndex
    (0 until 500000).foreach: i =>
      index.add(LogPosition(1 + i / 100000, (i % 100000) * 100), i, 1, 100, generation = 1 + i / 100000)
    val started = System.nanoTime()
    (0 until 2000).foreach: i =>
      index.minGenerationForSeqNo(i * 200L, 6)
      index.bytesFromGeneration(1 + i % 6)
    val took = (System.nanoTime() - started) / 1000000
    assert(took < 2000, s"4000 generation queries over 500000 operations took $took ms")
