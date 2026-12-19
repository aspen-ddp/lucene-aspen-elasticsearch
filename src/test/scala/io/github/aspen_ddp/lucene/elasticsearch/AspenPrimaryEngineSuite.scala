package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, AspenNrtReaderManager, DirectoryOptions, WriterFenced}
import org.apache.lucene.index.{IndexWriter, IndexWriterConfig}
import org.apache.lucene.store.AlreadyClosedException
import org.elasticsearch.action.support.PlainActionFuture
import org.elasticsearch.index.engine.{Engine, TranslogHandler}
import org.elasticsearch.index.translog.Translog
import org.elasticsearch.threadpool.{TestThreadPool, ThreadPool}

import java.io.IOException
import java.util.concurrent.TimeUnit
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Try

/** `AspenPrimaryEngine`: each refresh publishes the writer's point to Aspen, once translog recovery is done */
class AspenPrimaryEngineSuite extends AspenElasticsearchSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "aspen-primary-engine")

  private def open(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, opts)(using executionContext)

  /** `e` and its causes and suppressed exceptions, recursively */
  private def causes(e: Throwable): Seq[Throwable] =
    if e == null then Seq.empty
    else e +: (causes(e.getCause) ++ e.getSuppressed.toSeq.flatMap(causes))

  /** Runs `body` with the index, a writer directory and a bootstrapped shard's fixture at `term` over it, then closes
    * them
    */
  private def onShard[T](term: Long = 1L)(body: (AspenIndex, AspenDirectory, EngineFixture) => T): Future[T] =
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        val pool = new TestThreadPool("aspen-primary-engine")
        val fixture = EngineFixture(dir, pool, Translog.Durability.REQUEST)
        fixture.primaryTerm.set(term)
        try
          fixture.bootstrap()
          body(index, dir, fixture)
        finally
          fixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(dir.close())
    yield res

  /** What a reader on another directory of `index` shows: its document count and decoded user data */
  private def published(index: AspenIndex): (Int, CheckpointUserData.Decoded) =
    val dir = open(index)
    try
      val manager = new AspenNrtReaderManager(dir)
      try
        val reader = manager.acquire()
        try (reader.numDocs, CheckpointUserData.decode(AspenNrtReaderManager.segmentInfos(reader).getUserData))
        finally manager.release(reader)
      finally manager.close()
    finally dir.close()

  atest("a refresh publishes the writer's point, carrying the primary term and local checkpoint"):
    onShard(): (index, _, fixture) =>
      val engine = fixture.openEngine()
      try
        assert(engine.isInstanceOf[AspenPrimaryEngine], s"the factory made a ${engine.getClass.getName}")
        (0 until 3).foreach(i => fixture.index(engine, s"doc-$i"))
        engine.refresh("test")
        val (docs, data) = published(index)
        docs shouldBe 3
        data.primaryTerm shouldBe Some(fixture.primaryTerm.get)
        data.localCheckpoint shouldBe 2
        data.maxSeqNo shouldBe 2
      finally engine.close()

  atest("the primary never skips a scheduled refresh for search idleness, so its replicas keep up"):
    onShard(): (_, _, fixture) =>
      val engine = fixture.openEngine()
      try engine.allowSearchIdleOptimization() shouldBe false
      finally engine.close()

  atest("nothing is published before translog recovery completes"):
    onShard(): (index, _, fixture) =>
      val first = fixture.openEngine()
      try
        (0 until 3).foreach(i => fixture.index(first, s"doc-$i"))
        first.refresh("test")
      finally first.close()
      published(index) shouldBe (3, CheckpointUserData.Decoded(2, 2, Some(1)))
      // The new engine's writer holds the last commit (no documents) until its translog is replayed
      fixture.primaryTerm.set(2)
      val engine = fixture.newEngine()
      try
        engine.refresh("before-recovery")
        published(index) shouldBe (3, CheckpointUserData.Decoded(2, 2, Some(1)))
        engine.recoverFromTranslog(new TranslogHandler(fixture.mapperService), Long.MaxValue)
        engine.refresh("after-recovery")
        val (docs, data) = published(index)
        docs shouldBe 3
        data.primaryTerm shouldBe Some(2)
        data.localCheckpoint shouldBe 2
      finally engine.close()

  atest("a commit carries the primary term"):
    onShard(term = 3L): (_, _, fixture) =>
      val engine = fixture.openEngine()
      try
        fixture.index(engine, "doc-0")
        fixture.globalCheckpoint.set(engine.getPersistedLocalCheckpoint)
        engine.flush(true, true)
        val data = CheckpointUserData.decode(fixture.shard.store.readLastCommittedSegmentsInfo().getUserData)
        data.primaryTerm shouldBe Some(3)
        data.localCheckpoint shouldBe 0
      finally engine.close()

  atest("a failed publish is retried by the next scheduled refresh without a new write"):
    onShard(): (index, _, fixture) =>
      val engine = fixture.openEngine()
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        published(index)._1 shouldBe 1
        fixture.index(engine, "doc-1")
        @volatile var failed = false
        engine.asInstanceOf[AspenPrimaryEngine].beforePublish = () =>
          if !failed then
            failed = true
            throw new IOException("Aspen unreachable")
        // The publish fails transiently; the refresh itself succeeds and the engine's reader shows doc-1
        engine.refresh("failing")
        assert(failed, "the publish never ran")
        published(index)._1 shouldBe 1
        fixture.failures shouldBe empty
        // No new write: a scheduled refresh runs only if the engine says one is needed (IndexShard.scheduledRefresh)
        engine.refreshNeeded() shouldBe true
        val f = new PlainActionFuture[Engine.RefreshResult]()
        engine.maybeRefresh("scheduled", f)
        f.actionGet(30, TimeUnit.SECONDS)
        published(index)._1 shouldBe 2
        engine.refreshNeeded() shouldBe false
      finally engine.close()

  atest("a fenced publish fails the engine and the refresh"):
    onShard(): (index, _, fixture) =>
      val engine = fixture.openEngine()
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        fixture.index(engine, "doc-1")
        // A writer at a higher term takes write.lock as the first engine publishes, as `AspenEngineFactory` fences the
        // writers before it: the point's segments are written, its checkpoint record is refused. (Only the lock is
        // taken: a whole engine's writer would delete the first one's uncommitted files)
        val b = open(index)
        @volatile var taken = false
        engine.asInstanceOf[AspenPrimaryEngine].beforePublish = () =>
          if !taken then
            b.setLockToken(2L)
            b.obtainLock(AspenDirectory.WriteLock).close()
            taken = true
        try
          val e = intercept[Exception](engine.refresh("fenced"))
          assert(causes(e).exists(_.isInstanceOf[WriterFenced]), s"not fenced: $e")
          assert(taken, "the lock was never taken over")
          assert(fixture.failures.toArray.exists:
            case (_, f: Exception) => causes(f).exists(_.isInstanceOf[WriterFenced])
            case _ => false
          , s"the engine was not failed for the fence: ${fixture.failures}")
          intercept[AlreadyClosedException](engine.acquireSearcher("closed"))
          succeed
        finally Try(b.close())
      finally Try(engine.close())

  atest("an old primary that only refreshes after a takeover fails its engine for the fence"):
    onShard(): (index, _, fixture) =>
      val engine = fixture.openEngine()
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        // doc-1's segment is written but, its publish failing, not published: the publish is retried at each refresh
        fixture.index(engine, "doc-1")
        @volatile var failed = false
        engine.asInstanceOf[AspenPrimaryEngine].beforePublish = () =>
          if !failed then
            failed = true
            throw new IOException("Aspen unreachable")
        engine.refresh("failing")
        engine.refreshNeeded() shouldBe true
        // A new primary at a higher term takes write.lock; its writer deletes the files no commit references
        val b = open(index)
        b.setLockToken(2L)
        val successor = new IndexWriter(b, new IndexWriterConfig())
        try
          successor.commit()
          // No write reaches the old primary any more: only its refreshes run
          val e = intercept[Exception](engine.refresh("after-takeover"))
          assert(causes(e).exists(_.isInstanceOf[WriterFenced]), s"not fenced: $e")
          assert(fixture.failures.toArray.exists:
            case (_, f: Exception) => causes(f).exists(_.isInstanceOf[WriterFenced])
            case _ => false
          , s"the engine was not failed for the fence: ${fixture.failures}")
          intercept[AlreadyClosedException](engine.acquireSearcher("closed"))
          succeed
        finally
          Try(successor.close())
          Try(b.close())
      finally Try(engine.close())
