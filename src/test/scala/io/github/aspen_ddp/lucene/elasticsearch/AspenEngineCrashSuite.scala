package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, LockSuperseded, LogOptions, WriterFenced}
import org.apache.lucene.store.{Directory, FilterDirectory, Lock, LockObtainFailedException}
import org.elasticsearch.index.engine.Engine
import org.elasticsearch.index.translog.Translog
import org.elasticsearch.threadpool.{TestThreadPool, ThreadPool}
import org.scalatest.Assertion

import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Await, ExecutionContext, Future, blocking}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Crash and takeover at the engine level: a primary's engine on directory `a` stops renewing its lease without
  * closing (a crashed node), or a newer primary takes over at once, and an engine on directory `b`, over the same
  * Aspen index, opens through `AspenEngineFactory` and recovers from the Aspen translog
  */
class AspenEngineCrashSuite extends AspenElasticsearchSuite:
  /** Short leases. Not shorter than 3 s: a directory whose renewals all fail for `leaseExpiry` has lost its lease and
    * fails its writer, and with every suite running at once the in-memory Aspen system has stalled renewals for 1.5 s
    */
  private val fast = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 3.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "engine-crash")

  private def open(index: AspenIndex, options: DirectoryOptions = fast): AspenDirectory =
    AspenDirectory.open(index, options)(using executionContext)

  /** The old engine's side of a takeover */
  private final case class Old(fixture: EngineFixture, engine: Engine)

  /** `e` and its causes and suppressed exceptions, recursively */
  private def causes(e: Throwable): Seq[Throwable] =
    if e == null then Seq.empty
    else e +: (causes(e.getCause) ++ e.getSuppressed.toSeq.flatMap(causes))

  private def maxSeqNo(engine: Engine): Long = engine.getSeqNoStats(-1).getMaxSeqNo

  /** The new engine's global checkpoint, as `IndexShard` loads it from the translog before opening the engine */
  private def loadGlobalCheckpoint(fixture: EngineFixture, old: Engine): Unit =
    val uuid = fixture.shard.store.readLastCommittedSegmentsInfo().getUserData.get(Translog.TRANSLOG_UUID_KEY)
    fixture.globalCheckpoint.set(fixture.provider.readGlobalCheckpoint(fixture.shard.context, uuid))

  /** Opens a bootstrapped shard's engine on `a` with `provider` and runs `before` on it, crashes it (stops `a`'s lease
    * renewal without closing anything), opens an engine on `b` once the lease expires, and runs `after` on both. Checks
    * no local translog file was written, then closes everything
    */
  private def withTakeover[T](durability: Translog.Durability, provider: AspenTranslogProvider = AspenTranslogProvider())
                             (before: (EngineFixture, Engine) => T)
                             (after: (T, Old, EngineFixture, Engine) => Unit): Future[Assertion] =
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-engine-crash")
        val a = open(index)
        val b = open(index)
        val oldFixture = EngineFixture(a, pool, durability, provider)
        val newFixture = EngineFixture(b, pool, durability)
        try
          // Bootstrapped through a default provider: `provider`'s options (a long linger) are for the engine only
          val boot = EngineFixture(a, pool, durability)
          try boot.bootstrap()
          finally boot.close()
          val oldEngine = oldFixture.openEngine()
          try
            val result = before(oldFixture, oldEngine)
            a.stopLeaseRenewal()
            loadGlobalCheckpoint(newFixture, oldEngine)
            val newEngine = openOnceLeaseExpires(newFixture)
            try
              after(result, Old(oldFixture, oldEngine), newFixture, newEngine)
              assert(oldFixture.shard.translogFiles.isEmpty, "the old engine wrote local translog files")
              assert(newFixture.shard.translogFiles.isEmpty, "the new engine wrote local translog files")
            finally newEngine.close()
          finally Try(oldEngine.close())
        finally
          oldFixture.close()
          newFixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
    yield succeed

  /** Opens an engine on `fixture`'s shard, retrying while the crashed writer's lease still holds `write.lock`, so the
    * takeover happens as soon as the lease expires (checked against Aspen's clock, not the test's)
    */
  private def openOnceLeaseExpires(fixture: EngineFixture): Engine =
    val deadline = System.nanoTime() + 10.seconds.toNanos
    def attempt(): Engine =
      try fixture.openEngine()
      catch
        case e: Exception if causes(e).exists(_.isInstanceOf[LockObtainFailedException]) &&
          System.nanoTime() < deadline =>
          Thread.sleep(50)
          attempt()
    attempt()

  /** Indexes `count` documents `doc-<from>` onwards from `threads` threads, flushing once before `doc-<flushAt>` with
    * the global checkpoint raised to the persisted local checkpoint, and raising the global checkpoint to
    * `checkpointAt`'s value before its document. The global checkpoint only rises, as a primary's does. Gives the ids
    * acknowledged with their translog locations, and fails if any thread failed
    */
  private def indexConcurrently(fixture: EngineFixture, engine: Engine, from: Int, count: Int,
                                flushAt: Option[Int], checkpointAt: Option[(Int, Long)] = None,
                                threads: Int = 8): Seq[(String, Translog.Location)] =
    def raise(gcp: Long): Unit = fixture.globalCheckpoint.accumulateAndGet(gcp, math.max): Unit
    val next = AtomicInteger(from)
    val acked = new ConcurrentLinkedQueue[(String, Translog.Location)]()
    val errors = new ConcurrentLinkedQueue[Throwable]()
    val workers = (0 until threads).map: _ =>
      new Thread(() =>
        try
          var n = next.getAndIncrement()
          while n < from + count do
            if flushAt.contains(n) then
              raise(engine.getPersistedLocalCheckpoint)
              engine.flush(true, true)
            checkpointAt.filter(_._1 == n).foreach((_, gcp) => raise(gcp))
            val result = fixture.index(engine, s"doc-$n")
            acked.add((s"doc-$n", result.getTranslogLocation))
            n = next.getAndIncrement()
        catch case e: Throwable => errors.add(e): Unit
      )
    workers.foreach(_.start())
    workers.foreach(_.join(120000))
    errors.asScala.headOption.foreach(e => throw e)
    acked.asScala.toVector

  atest("every acknowledged operation survives a crash without a flush"):
    // Each batch lingers 5 s before it commits, longer than the takeover takes once the engine stops renewing its
    // lease (3 s): an operation acknowledged before it is durable would still be in a lingering batch at the crash,
    // fenced when that batch commits, and missing on the new engine. No sync follows the indexing; only each
    // acknowledgement's own
    val provider = AspenTranslogProvider(LogOptions(linger = 5.seconds))
    withTakeover(Translog.Durability.REQUEST, provider) { (fixture, engine) =>
      // Every sync covering an operation from doc-36 on is enqueued after the global checkpoint is raised to 30
      val acked = indexConcurrently(fixture, engine, 0, 40, flushAt = None, checkpointAt = Some((36, 30L)),
        threads = 20)
      (acked.map(_._1), engine.getLastSyncedGlobalCheckpoint)
    } { (result, _, fixture, engine) =>
      val (acked, lastSynced) = result
      acked.size shouldBe 40
      acked.filterNot(fixture.found(engine, _)) shouldBe empty
      lastSynced shouldBe 30
      maxSeqNo(engine) shouldBe 39
      engine.getPersistedLocalCheckpoint shouldBe maxSeqNo(engine)
      engine.getLastSyncedGlobalCheckpoint shouldBe lastSynced
    }

  atest("async: everything synced before the crash survives; of the rest, a prefix of the log may"):
    withTakeover(Translog.Durability.ASYNC) { (fixture, engine) =>
      val synced = indexConcurrently(fixture, engine, 0, 150, flushAt = Some(100))
      fixture.globalCheckpoint.set(140)
      engine.syncTranslog()
      val lastSynced = engine.getLastSyncedGlobalCheckpoint
      val unsynced = indexConcurrently(fixture, engine, 150, 50, flushAt = None)
      (synced.map(_._1), unsynced, lastSynced)
    } { (result, _, fixture, engine) =>
      val (synced, unsynced, lastSynced) = result
      synced.size shouldBe 150
      lastSynced shouldBe 140
      synced.filterNot(fixture.found(engine, _)) shouldBe empty
      // Unsynced operations may be lost, but only from the first one fenced on: batches commit in log order
      val survived = unsynced.sortBy(_._2).map((id, _) => fixture.found(engine, id))
      survived.dropWhile(identity).filter(identity) shouldBe empty
      engine.getPersistedLocalCheckpoint should be >= 149L
      engine.getLastSyncedGlobalCheckpoint shouldBe lastSynced
    }

  atest("the old engine can neither append nor commit after the takeover"):
    withTakeover(Translog.Durability.REQUEST) { (fixture, engine) =>
      indexConcurrently(fixture, engine, 0, 20, flushAt = None).map(_._1)
    } { (acked, old, fixture, engine) =>
      val failure = intercept[Exception](old.fixture.index(old.engine, "zombie"))
      assert(causes(failure).exists(_.isInstanceOf[WriterFenced]), s"not fenced: $failure")
      intercept[Exception](old.engine.flush(true, true))
      assert(!old.fixture.failures.isEmpty, "the old engine was not failed")
      fixture.found(engine, "zombie") shouldBe false
      acked.filterNot(fixture.found(engine, _)) shouldBe empty
    }

  /** An engine at `oldTerm` on directory `oldDir` (`a`, or a wrapper over it), which keeps renewing its lease, indexes
    * doc-0 to doc-9; then `body` runs with a fixture at `newTerm` on directory `b` (`lockWait` 10 s) over the same
    * index, with its global checkpoint loaded, and the old side
    */
  private def withTerms(oldTerm: Long, newTerm: Long, wrap: AspenDirectory => Directory = identity,
                        durability: Translog.Durability = Translog.Durability.REQUEST)
                       (body: (Old, EngineFixture) => Unit): Future[Assertion] =
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-engine-crash")
        val a = open(index)
        val b = open(index, fast.copy(lockWait = 10.seconds))
        val oldFixture = EngineFixture(wrap(a), pool, durability)
        val newFixture = EngineFixture(b, pool, Translog.Durability.REQUEST)
        oldFixture.primaryTerm.set(oldTerm)
        newFixture.primaryTerm.set(newTerm)
        try
          oldFixture.bootstrap()
          val oldEngine = oldFixture.openEngine()
          try
            (0 until 10).foreach(i => oldFixture.index(oldEngine, s"doc-$i"))
            loadGlobalCheckpoint(newFixture, oldEngine)
            body(Old(oldFixture, oldEngine), newFixture)
          finally Try(oldEngine.close())
        finally
          oldFixture.close()
          newFixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
    yield succeed

  atest("a takeover at a higher term fences the old engine at once"):
    withTerms(1L, 2L): (old, newFixture) =>
      val started = System.nanoTime()
      val newEngine = newFixture.openEngine()
      try
        val took = (System.nanoTime() - started).nanos
        // The design promises no wait for the lease or lockWait (10 s), not a speed
        assert(took < 5.seconds, s"the new engine took $took to open")
        (0 until 10).map(i => s"doc-$i").filterNot(newFixture.found(newEngine, _)) shouldBe empty
        val failure = intercept[Exception](old.fixture.index(old.engine, "zombie"))
        assert(causes(failure).exists(_.isInstanceOf[WriterFenced]), s"not fenced: $failure")
        // A failed sync fails the write, not the engine, as with Elasticsearch's translog: the engine fails on its next
        // operation, which meets the translog's tragic exception
        intercept[Exception](old.fixture.index(old.engine, "zombie-2"))
        assert(!old.fixture.failures.isEmpty, "the old engine was not failed")
        newFixture.found(newEngine, "zombie") shouldBe false
      finally newEngine.close()

  atest("a write whose log broke before its sync was asked for is not acknowledged"):
    // ASYNC only so that the test asks for the syncs itself, at the worst moment
    withTerms(1L, 2L, durability = Translog.Durability.ASYNC): (old, newFixture) =>
      val newEngine = newFixture.openEngine()
      try
        val location = old.fixture.index(old.engine, "zombie").getTranslogLocation
        // The log breaks on its own: the fenced writer's batch fails with nobody waiting for it
        val deadline = 10.seconds.fromNow
        while Try(old.fixture.index(old.engine, "zombie-2")).isSuccess do
          assert(deadline.hasTimeLeft(), "the old engine was not fenced")
          Thread.sleep(20)
        val failure = intercept[Exception](old.fixture.sync(old.engine, location))
        assert(causes(failure).exists(_.isInstanceOf[WriterFenced]), s"not fenced: $failure")
        newFixture.found(newEngine, "zombie") shouldBe false
      finally newEngine.close()

  atest("an engine at a lower term fails at once with LockSuperseded"):
    withTerms(2L, 1L): (old, newFixture) =>
      val started = System.nanoTime()
      val e = intercept[Exception](newFixture.openEngine())
      assert((System.nanoTime() - started).nanos < 5.seconds, "the lower term waited for the lock")
      assert(causes(e).exists(_.isInstanceOf[LockSuperseded]), s"not LockSuperseded: $e")
      old.fixture.index(old.engine, "after-refusal")
      old.fixture.found(old.engine, "after-refusal") shouldBe true
      assert(old.fixture.failures.isEmpty, s"the old engine failed: ${old.fixture.failures}")

  atest("Review Focus 4: a takeover during the old engine's flush"):
    // The old engine's commit stops before it publishes its segments file (Lucene's finishCommit renames
    // pending_segments_N to segments_N) until the new engine has taken over
    val inCommit = new CountDownLatch(1)
    val resume = new CountDownLatch(1)
    @volatile var armed = false
    def blockingCommits(a: AspenDirectory): Directory = new FilterDirectory(a):
      override def rename(source: String, dest: String): Unit =
        if armed && dest.startsWith("segments_") then
          inCommit.countDown()
          resume.await(30, TimeUnit.SECONDS)
        super.rename(source, dest)
    withTerms(1L, 2L, blockingCommits): (old, newFixture) =>
      armed = true
      old.fixture.globalCheckpoint.set(old.engine.getPersistedLocalCheckpoint)
      val flushing = Future(blocking(old.engine.flush(true, true)))(using ExecutionContext.global)
      assert(inCommit.await(30, TimeUnit.SECONDS), "the old engine's flush never reached its commit")
      val newEngine = newFixture.openEngine()
      try
        resume.countDown()
        val flushed = Try(Await.result(flushing, 60.seconds))
        assert(flushed.isFailure, "the old engine's commit succeeded after the takeover")
        (0 until 10).map(i => s"doc-$i").filterNot(newFixture.found(newEngine, _)) shouldBe empty
        maxSeqNo(newEngine) shouldBe 9
        // The new engine goes on, and commits
        newFixture.index(newEngine, "after-takeover")
        newFixture.globalCheckpoint.set(newEngine.getPersistedLocalCheckpoint)
        newEngine.flush(true, true)
        newFixture.found(newEngine, "after-takeover") shouldBe true
      finally
        resume.countDown()
        newEngine.close()

  /** An engine opening while the old writer still holds `write.lock`, as a promoted replica's does. Directory `b` waits
    * up to 10 s for the lock; its wrapper records the first wait's start, with the stack, so the old engine works on
    * (indexing doc-10 to doc-39 with `REQUEST` durability and syncing, and with `flushDuringWait` committing and
    * trimming its translog after doc-29) while the new one is known to be waiting, in `AspenEngineFactory`, before
    * `InternalEngine` reads the last commit. Then the old writer's lease lapses, and the new engine opens and must hold
    * every operation, with its checkpoints at seq no 39, and go on at 40. The old writer stays fenced
    */
  private def openWhileOldWriterWorks(flushDuringWait: Boolean): Future[Assertion] =
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-engine-crash")
        val a = open(index)
        val b = open(index, fast.copy(lockWait = 10.seconds))
        val waiting = new CountDownLatch(1)
        @volatile var waitStack: Seq[StackTraceElement] = Seq.empty
        val waiter = new FilterDirectory(b):
          override def obtainLock(name: String): Lock =
            if name == AspenDirectory.WriteLock && waiting.getCount > 0 then
              waitStack = Thread.currentThread.getStackTrace.toSeq
              waiting.countDown()
            super.obtainLock(name)
        val oldFixture = EngineFixture(a, pool, Translog.Durability.REQUEST)
        val newFixture = EngineFixture(waiter, pool, Translog.Durability.REQUEST)
        try
          oldFixture.bootstrap()
          val oldEngine = oldFixture.openEngine()
          try
            (0 until 10).foreach(i => oldFixture.index(oldEngine, s"doc-$i"))
            loadGlobalCheckpoint(newFixture, oldEngine)
            val opening = Future(blocking(newFixture.openEngine()))(using ExecutionContext.global)
            assert(waiting.await(10, TimeUnit.SECONDS), "the new engine never asked for write.lock")
            assert(waitStack.exists(_.getClassName == classOf[AspenEngineFactory].getName),
              s"the new engine waited for write.lock outside the factory: ${waitStack.mkString("\n")}")
            // The new engine waits; the old writer's lease is live
            (10 until 30).foreach(i => oldFixture.index(oldEngine, s"doc-$i"))
            oldFixture.globalCheckpoint.set(oldEngine.getPersistedLocalCheckpoint)
            oldEngine.syncTranslog()
            if flushDuringWait then oldEngine.flush(true, true)
            (30 until 40).foreach(i => oldFixture.index(oldEngine, s"doc-$i"))
            assert(!opening.isCompleted, s"the new engine opened while the old lease was live: ${opening.value}")
            assert(oldFixture.failures.isEmpty, s"the old engine failed: ${oldFixture.failures}")
            a.stopLeaseRenewal()
            val newEngine = Await.result(opening, 30.seconds)
            try
              (0 until 40).map(i => s"doc-$i").filterNot(newFixture.found(newEngine, _)) shouldBe empty
              maxSeqNo(newEngine) shouldBe 39
              newEngine.getProcessedLocalCheckpoint shouldBe 39
              newEngine.getPersistedLocalCheckpoint shouldBe 39
              newFixture.index(newEngine, "after-takeover")
              newFixture.found(newEngine, "after-takeover") shouldBe true
              maxSeqNo(newEngine) shouldBe 40
              newEngine.getPersistedLocalCheckpoint shouldBe 40
              val append = intercept[Exception](oldFixture.index(oldEngine, "zombie"))
              assert(causes(append).exists(_.isInstanceOf[WriterFenced]), s"the old append was not fenced: $append")
              intercept[Exception](oldEngine.flush(true, true))
              newFixture.found(newEngine, "zombie") shouldBe false
              assert(oldFixture.shard.translogFiles.isEmpty && newFixture.shard.translogFiles.isEmpty,
                "an engine wrote local translog files")
            finally newEngine.close()
          finally Try(oldEngine.close())
        finally
          oldFixture.close()
          newFixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
    yield succeed

  atest("an engine waiting for write.lock touches the old writer's translog only once it holds the lock"):
    openWhileOldWriterWorks(flushDuringWait = false)

  atest("an engine waiting for write.lock reads the commit the old writer made meanwhile"):
    openWhileOldWriterWorks(flushDuringWait = true)
