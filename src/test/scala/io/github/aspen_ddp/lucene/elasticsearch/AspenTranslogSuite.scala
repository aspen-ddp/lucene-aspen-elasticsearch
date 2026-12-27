package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, LogOptions}
import org.apache.lucene.store.AlreadyClosedException
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.IndexSettings
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.index.translog.Translog

import java.io.IOException
import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}
import scala.concurrent.{Await, Future, Promise}
import scala.concurrent.duration.*
import scala.util.Try

class AspenTranslogSuite extends AspenTranslogSuiteBase:
  override def holder: String = "aspen-translog"

  import AspenClusterOps.eventually
  import Batches.{indexed, noOp, preflightError}

  atest("an operation synced is durable in Aspen and reported persisted"):
    onTranslog(): (fixture, translog) =>
      val locations = (0 until 10).map(i => translog.add(op(s"doc-$i", i)))
      translog.ensureSynced(locations.last, fixture.globalCheckpoint.get) shouldBe true
      fixture.persisted.sorted shouldBe (0L until 10L)
      val stored = records(fixture.dir).map(_._2)
      stored.collect { case OpRecord(o) => o.seqNo }.sorted shouldBe (0L until 10L)
      assert(stored.exists(_.isInstanceOf[GlobalCheckpointRecord]))

  atest("readOperation returns the operation at its location, from the window and from Aspen"):
    def check(provider: AspenTranslogProvider, indexName: String) =
      onTranslog(provider, indexName = indexName): (_, translog) =>
        val locations = (0 until 5).map(i => translog.add(op(s"doc-$i", i, source = s"""{"n":$i}""")))
        locations.zipWithIndex.foreach: (location, i) =>
          val read = translog.readOperation(location, -1)
          idOf(read) shouldBe s"doc-$i"
          read.seqNo shouldBe i.toLong
          sourceOf(read) shouldBe s"""{"n":$i}"""
        succeed
    for
      _ <- check(AspenTranslogProvider(), "window")
      res <- check(AspenTranslogProvider(readWindowBytes = 0), "aspen")
    yield res

  atest("stats count total and uncommitted operations"):
    onTranslog(): (fixture, translog) =>
      (0 until 5).foreach(i => translog.add(op(s"doc-$i", i)))
      fixture.deletionPolicy.setLocalCheckpointOfSafeCommit(4)
      (5 until 8).foreach(i => translog.add(op(s"doc-$i", i)))
      val before = translog.stats()
      before.estimatedNumberOfOperations shouldBe 8
      before.getUncommittedOperations shouldBe 3
      translog.getMaxSeqNo shouldBe 7
      translog.sync()
      translog.trimUnreferencedReaders()
      val after = translog.stats()
      after.estimatedNumberOfOperations shouldBe 3
      after.getUncommittedSizeInBytes shouldBe after.getTranslogSizeInBytes

  atest("syncNeeded until a sync"):
    onTranslog(): (fixture, translog) =>
      translog.syncNeeded() shouldBe false
      (0 until 5).foreach(i => translog.add(op(s"doc-$i", i)))
      translog.syncNeeded() shouldBe true
      translog.sync()
      translog.syncNeeded() shouldBe false
      fixture.persisted.sorted shouldBe (0L until 5L)

  atest("the last synced global checkpoint follows each sync"):
    onTranslog(): (fixture, translog) =>
      (0 until 5).foreach(i => translog.add(op(s"doc-$i", i)))
      fixture.globalCheckpoint.set(3)
      translog.syncNeeded() shouldBe true
      translog.sync()
      translog.getLastSyncedGlobalCheckpoint shouldBe 3
      fixture.provider.readGlobalCheckpoint(fixture.shard.context, translog.getTranslogUUID) shouldBe 3

  atest("ensureSynced syncs a durable location again for a newer global checkpoint"):
    onTranslog(): (fixture, translog) =>
      val location = translog.add(op("doc-0", 0))
      translog.ensureSynced(location, -1) shouldBe true
      translog.ensureSynced(location, -1) shouldBe false
      fixture.globalCheckpoint.set(0)
      translog.ensureSynced(location, 0) shouldBe true
      translog.getLastSyncedGlobalCheckpoint shouldBe 0
      translog.ensureSynced(location, 0) shouldBe false

  atest("concurrent adds and syncs persist every sequence number"):
    onTranslog(): (fixture, translog) =>
      val threads = (0 until 4).map: t =>
        new Thread(() => (0 until 50).foreach(i => translog.add(op(s"doc-$t-$i", t * 50L + i))))
      val syncer = new Thread(() => (0 until 20).foreach(_ => translog.sync()))
      (syncer +: threads).foreach(_.start())
      (syncer +: threads).foreach(_.join(60000))
      translog.sync()
      fixture.persisted.sorted shouldBe (0L until 200L)
      translog.syncNeeded() shouldBe false
      translog.stats().estimatedNumberOfOperations shouldBe 200

  atest("a term newer than the current one is refused, for an operation and for a batch"):
    onTranslog(): (_, translog) =>
      val before = translog.getLastWriteLocation
      intercept[IllegalArgumentException](translog.add(op("doc-0", 0, term = 2)))
      intercept[IllegalArgumentException](translog.add(Batches.batch(2, indexed(0, "a"))))
      translog.getLastWriteLocation shouldBe before
      translog.stats().estimatedNumberOfOperations shouldBe 0

  atest("a batch is read back by row"):
    onTranslog(): (fixture, translog) =>
      val location = translog.add(Batches.batch(1, indexed(0, "a"), noOp(1), preflightError, indexed(2, "c")))
      val first = translog.readOperation(location, 0)
      idOf(first) shouldBe "a"
      first.seqNo shouldBe 0
      sourceOf(first) shouldBe Batches.source(0)
      idOf(translog.readOperation(location, 3)) shouldBe "c"
      // As Translog's: only an indexed row reads back by row
      intercept[IOException](translog.readOperation(location, 1))
      translog.getMaxSeqNo shouldBe 2
      translog.stats().estimatedNumberOfOperations shouldBe 3
      translog.ensureSynced(location, -1) shouldBe true
      // A batch's rows are reported persisted together
      fixture.persistedCalls.contains(Seq(0L, 1L, 2L)) shouldBe true

  atest("a negative row on a batch fails"):
    onTranslog(): (_, translog) =>
      val location = translog.add(Batches.batch(1, indexed(0, "a")))
      intercept[IOException](translog.readOperation(location, -1))
      succeed

  atest("a snapshot yields a batch's rows as operations"):
    onTranslog(): (_, translog) =>
      translog.add(op("doc-0", 0))
      translog.add(Batches.batch(1, indexed(1, "b"), noOp(2), preflightError, indexed(3, "d")))
      translog.add(op("doc-4", 4))
      val all = drain(translog.newSnapshot(0, Long.MaxValue))
      all.map(_.seqNo) shouldBe Vector(0L, 1L, 2L, 3L, 4L)
      all.map(_.opType) shouldBe Vector(Translog.Operation.Type.INDEX, Translog.Operation.Type.INDEX,
        Translog.Operation.Type.NO_OP, Translog.Operation.Type.INDEX, Translog.Operation.Type.INDEX)
      all(2).asInstanceOf[Translog.NoOp].reason shouldBe "no-op 2"
      idOf(all(3)) shouldBe "d"
      drain(translog.newSnapshot(2, 3)).map(_.seqNo) shouldBe Vector(2L, 3L)

  atest("rollGeneration syncs and advances the generation; getMinGenerationForSeqNo and sizeInBytesByMinGen follow"):
    onTranslog(): (fixture, translog) =>
      val first = translog.currentFileGeneration
      (0 until 3).foreach(i => translog.add(op(s"doc-$i", i)))
      translog.rollGeneration()
      translog.syncNeeded() shouldBe false
      fixture.persisted.sorted shouldBe Seq(0L, 1L, 2L)
      translog.currentFileGeneration shouldBe first + 1
      translog.getGeneration.translogFileGeneration shouldBe first + 1
      translog.getGeneration.translogUUID shouldBe fixture.translogUUID
      val later = (3 until 5).map(i => translog.add(op(s"doc-$i", i)))
      later.head.generation shouldBe first + 1
      translog.getMinGenerationForSeqNo(0).translogFileGeneration shouldBe first
      translog.getMinGenerationForSeqNo(3).translogFileGeneration shouldBe first + 1
      translog.getMinGenerationForSeqNo(5).translogFileGeneration shouldBe first + 1
      val total = translog.stats().getTranslogSizeInBytes
      translog.sizeInBytesByMinGen(first) shouldBe total
      val newest = translog.sizeInBytesByMinGen(first + 1)
      assert(newest > 0 && newest < total, s"$newest of $total")
      assert(translog.getLastWriteLocation.compareTo(later.last) >= 0)

  atest("shouldRollGeneration past the generation threshold"):
    val settings = Settings.builder()
      .put(IndexSettings.INDEX_TRANSLOG_GENERATION_THRESHOLD_SIZE_SETTING.getKey, "1kb").build()
    onTranslog(settings = settings): (_, translog) =>
      translog.shouldRollGeneration() shouldBe false
      var i = 0
      while !translog.shouldRollGeneration() && i < 100 do
        translog.add(op(s"doc-$i", i, source = s"""{"pad":"${"x" * 100}"}"""))
        i += 1
      assert(i > 1 && i < 100, s"rolled after $i operations")
      translog.rollGeneration()
      translog.shouldRollGeneration() shouldBe false

  atest("a reopened translog starts above every recorded generation"):
    onTranslog(): (fixture, translog) =>
      val first = translog.currentFileGeneration
      val location = translog.add(op("doc-0", 0))
      translog.rollGeneration()
      translog.rollGeneration()
      translog.currentFileGeneration shouldBe first + 2
      translog.sync()
      translog.close()
      val reopened = fixture.open()
      try
        reopened.currentFileGeneration shouldBe first + 3
        reopened.getMinGenerationForSeqNo(0).translogFileGeneration shouldBe first + 3
        val next = reopened.add(op("doc-1", 1))
        assert(location.compareTo(next) < 0, s"$location sorts after $next")
        drain(reopened.newSnapshot(0, Long.MaxValue)).map(_.seqNo) shouldBe Vector(0L, 1L)
      finally reopened.close()

  atest("Review Focus 1: a previous translog's location, given to a new one's ensureSynced, syncs through its " +
      "position and reports no later operation persisted before its own sync"):
    // The new translog's batches linger, so an operation it adds stays in flight until a sync or the linger ends
    val lingering = AspenTranslogProvider(LogOptions(linger = 3.seconds))
    onTranslog(): (fixture, translog) =>
      translog.add(op("doc-0", 0))
      val old = translog.add(op("doc-1", 1))
      translog.sync()
      translog.rollGeneration()
      translog.rollGeneration()
      translog.close()
      val reopened = fixture.open(lingering)
      try
        val later = reopened.add(op("doc-2", 2))
        assert(old.compareTo(later) < 0, s"$old sorts after $later")
        reopened.ensureSynced(old, fixture.globalCheckpoint.get) shouldBe false
        fixture.persisted should not contain 2L
        reopened.syncNeeded() shouldBe true
        reopened.ensureSynced(later, fixture.globalCheckpoint.get) shouldBe true
        fixture.persisted should contain(2L)
      finally reopened.close()

  atest("Review Focus 1: a crashed translog's durable operations, with no checkpoint record after them, are synced " +
      "by the new one's ensureSynced for the old location"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        val other = open(index)
        val fixture = TranslogFixture(dir)
        val successor = TranslogFixture(other)
        try
          fixture.bootstrap()
          val crashed = fixture.open()
          val old = crashed.add(op("doc-0", 0))
          // The operation's batch commits on its own (no linger); no sync writes a checkpoint record after it
          val deadline = System.nanoTime() + 30.seconds.toNanos
          while !fixture.persisted.contains(0L) && System.nanoTime() < deadline do Thread.sleep(10)
          fixture.persisted should contain(0L)
          records(dir).last._2 shouldBe a[OpRecord]
          // A newer primary takes over at once, without the old translog closing
          successor.adopt(fixture.translogUUID)
          successor.primaryTerm.set(2)
          other.setLockToken(2)
          val reopened = successor.open()
          try
            reopened.ensureSynced(old, successor.globalCheckpoint.get) shouldBe true
            records(dir).last._2 shouldBe a[GlobalCheckpointRecord]
            reopened.ensureSynced(old, successor.globalCheckpoint.get) shouldBe false
          finally reopened.close()
        finally
          Try(successor.close())
          Try(fixture.close())
          Try(dir.close())
          Try(other.close())
    yield res

  atest("a reopened translog has nothing to sync at its last write location"):
    onTranslog(): (fixture, translog) =>
      translog.add(op("doc-0", 0))
      translog.close()
      val reopened = fixture.open()
      try
        val last = reopened.getLastWriteLocation
        reopened.ensureSynced(last, fixture.globalCheckpoint.get) shouldBe false
        reopened.syncNeeded() shouldBe false
        val next = reopened.add(op("doc-1", 1))
        assert(last.compareTo(next) < 0, s"$last sorts after $next")
      finally reopened.close()

  atest("a fenced translog fails its sync and reports the tragic exception"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        val other = open(index)
        val fixture = TranslogFixture(dir)
        try
          fixture.bootstrap()
          val translog = fixture.open()
          val durable = translog.add(op("doc-0", 0))
          translog.sync()
          // A newer primary takes write.lock at once, fencing this writer
          other.setLockToken(2)
          val lock = other.obtainLock(AspenDirectory.WriteLock)
          try
            val lost = translog.add(op("doc-1", 1))
            intercept[Exception](translog.sync())
            translog.isOpen shouldBe false
            assert(translog.getTragicException != null)
            intercept[AlreadyClosedException](translog.add(op("doc-2", 2)))
            // Not AlreadyClosedException, which the engine takes for "synced when it was closed", and acknowledges
            val e = intercept[IOException](translog.ensureSynced(lost, fixture.globalCheckpoint.get))
            e.getCause shouldBe translog.getTragicException
            // What was durable before is acknowledged
            translog.ensureSynced(durable, fixture.globalCheckpoint.get) shouldBe false
          finally lock.close()
        finally
          Try(fixture.close())
          Try(dir.close())
          Try(other.close())
    yield res

  /** The batches of the translog that `onHeldBatches` runs on, which wait to be sent once `hold` is called */
  private final class HeldBatches(link: NodeLink):
    private val sent = new LinkedBlockingQueue[Promise[Unit]]()

    def hold(): Unit = link.beforeTransaction = () =>
      // Leases go on being renewed
      if Thread.currentThread.getStackTrace.exists(_.getMethodName.contains("commitBatch")) then
        val go = Promise[Unit]()
        sent.add(go)
        go.future
      else
        Future.unit

    /** Waits for the next batch to be about to be sent: completing the promise sends it, failing it breaks the log */
    def next(): Promise[Unit] =
      Option(sent.poll(30, TimeUnit.SECONDS)).getOrElse(fail("no batch was sent"))

  /** Runs `body` on a translog with one durable operation, whose location it is given, and its batches */
  private def onHeldBatches(body: (TranslogFixture, AspenTranslog, Translog.Location, HeldBatches) => Unit) =
    for
      _ <- newIndex()
      link = NodeLink(client)(using executionContext)
      index <- AspenIndex.open(link.client, testName)(using executionContext)
      _ <- blockingly:
        val dir = open(index)
        val fixture = TranslogFixture(dir)
        try
          fixture.bootstrap()
          val translog = fixture.open()
          val durable = translog.add(op("doc-0", 0))
          translog.sync()
          body(fixture, translog, durable, HeldBatches(link))
        finally
          link.cut()
          Try(fixture.close())
          Try(dir.close())
    yield succeed

  /** Runs `body` on a thread of its own, and gives what it threw, if anything */
  private def onThread(body: => Unit): Future[Option[Throwable]] =
    val done = Promise[Option[Throwable]]()
    val run: Runnable = () =>
      try
        body
        done.success(None)
      catch case e: Throwable => done.success(Some(e))
    new Thread(run).start()
    done.future

  /** `location` is not synced, and says so, until its batch `held` commits. The durable ones are, all along */
  private def assertUnsyncedUntil(held: Promise[Unit], fixture: TranslogFixture, translog: AspenTranslog,
                                  durable: Translog.Location, location: Translog.Location): Unit =
    val gcp = fixture.globalCheckpoint.get
    translog.isOpen shouldBe false
    translog.getTragicException shouldBe null
    // Not AlreadyClosedException, which the engine takes for "synced when it was closed", and acknowledges
    intercept[IOException](translog.ensureSynced(location, gcp))
    // A write that is durable is acknowledged: by false, or, asked for with a newer global checkpoint, which a closed
    // translog does not write, by the exception that the engine takes for it. So is that checkpoint alone
    translog.ensureSynced(durable, SequenceNumbers.NO_OPS_PERFORMED) shouldBe false
    intercept[AlreadyClosedException](translog.ensureSynced(durable, gcp + 1))
    intercept[AlreadyClosedException](translog.ensureSynced(Translog.Location.EMPTY, gcp + 1))
    held.success(())
    eventually(30.seconds)(Try(translog.ensureSynced(location, SequenceNumbers.NO_OPS_PERFORMED)).isSuccess) shouldBe
      true

  atest("a write added while close waits for its sync is not synced by it"):
    onHeldBatches: (fixture, translog, durable, batches) =>
      batches.hold()
      // Gives `close` a record to write, alone in its batch
      fixture.globalCheckpoint.set(0)
      val closed = onThread(translog.close())
      val last = batches.next()
      val location = translog.add(op("doc-1", 1))
      last.success(())
      Await.result(closed, 30.seconds) shouldBe None
      assertUnsyncedUntil(batches.next(), fixture, translog, durable, location)

  atest("a write whose translog's close was interrupted is not synced by it"):
    onHeldBatches: (fixture, translog, durable, batches) =>
      batches.hold()
      val location = translog.add(op("doc-1", 1))
      val held = batches.next()
      val closed = onThread:
        Thread.currentThread.interrupt()
        translog.close()
      Await.result(closed, 30.seconds).get shouldBe an[InterruptedException]
      assertUnsyncedUntil(held, fixture, translog, durable, location)

  atest("a write that close synced is acknowledged"):
    onTranslog(): (fixture, translog) =>
      val location = translog.add(op("doc-0", 0))
      translog.close()
      translog.ensureSynced(location, fixture.globalCheckpoint.get) shouldBe false

  atest("close syncs, and a closed translog refuses operations"):
    onTranslog(): (fixture, translog) =>
      translog.add(op("doc-0", 0))
      translog.close()
      translog.isOpen shouldBe false
      translog.getTragicException shouldBe null
      intercept[AlreadyClosedException](translog.add(op("doc-1", 1)))
      fixture.persisted shouldBe Seq(0L)
      loggedSeqNos(fixture.dir) shouldBe Seq(0L)

  atest("totalDiskSpace is the space of the shard path's file store"):
    onTranslog(): (_, translog) =>
      assert(translog.totalDiskSpace().getBytes > 0)
