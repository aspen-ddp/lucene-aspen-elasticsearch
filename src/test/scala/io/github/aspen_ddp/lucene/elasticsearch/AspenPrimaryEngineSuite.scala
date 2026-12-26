package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, AspenNrtReaderManager, BlockCache, DirectoryOptions,
  Prewarm, PrewarmOptions, WriterFenced}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, SegmentReader}
import org.apache.lucene.store.{AlreadyClosedException, FilterDirectory}
import org.elasticsearch.action.support.PlainActionFuture
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.IndexSettings
import org.elasticsearch.index.engine.{Engine, TranslogHandler}
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.index.translog.Translog
import org.elasticsearch.threadpool.{TestThreadPool, ThreadPool}
import org.scalatest.Assertion

import java.io.IOException
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, Semaphore, TimeUnit}
import scala.concurrent.{Await, ExecutionContext, Future, blocking}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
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

  /** Runs `body` with the index, a writer directory and a bootstrapped shard's fixture at `term` over it, with
    * `settings` added to its index settings, then closes them
    */
  private def onShard[T](term: Long = 1L, settings: Settings = Settings.EMPTY)
                         (body: (AspenIndex, AspenDirectory, EngineFixture) => T): Future[T] =
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        val pool = new TestThreadPool("aspen-primary-engine")
        val fixture = EngineFixture(dir, pool, Translog.Durability.REQUEST, settings = settings)
        fixture.primaryTerm.set(term)
        try
          fixture.bootstrap()
          body(index, dir, fixture)
        finally
          fixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(dir.close())
    yield res

  /** What a reader on another directory of `index` shows: its document count, decoded user data and point's version
    * (`SegmentInfos.getVersion`)
    */
  private def published(index: AspenIndex): (Int, CheckpointUserData.Decoded, Long) =
    val dir = open(index)
    try
      val manager = new AspenNrtReaderManager(dir)
      try
        val reader = manager.acquire()
        try
          val infos = AspenNrtReaderManager.segmentInfos(reader)
          (reader.numDocs, CheckpointUserData.decode(infos.getUserData), infos.getVersion)
        finally manager.release(reader)
      finally manager.close()
    finally dir.close()

  atest("a flush listener completes at once with the last commit's generation, flushing nothing"):
    onShard(): (_, _, fixture) =>
      val engine = fixture.openEngine()
      val location =
        try
          val before = engine.getLastCommittedSegmentInfos.getGeneration
          val location = fixture.index(engine, "1").getTranslogLocation
          val listener = new PlainActionFuture[java.lang.Long]()
          engine.addFlushListener(location, listener)
          assert(listener.isDone, "the listener waits for a flush")
          listener.actionGet().longValue shouldBe before
          engine.getLastCommittedSegmentInfos.getGeneration shouldBe before
          location
        finally engine.close()
      val closed = new PlainActionFuture[java.lang.Long]()
      engine.addFlushListener(location, closed)
      assert(closed.isDone, "the listener of a closed engine waits")
      intercept[AlreadyClosedException](closed.actionGet())
      succeed

  atest("a refresh publishes the writer's point, carrying the primary term and local checkpoint"):
    onShard(): (index, _, fixture) =>
      val engine = fixture.openEngine()
      try
        assert(engine.isInstanceOf[AspenPrimaryEngine], s"the factory made a ${engine.getClass.getName}")
        (0 until 3).foreach(i => fixture.index(engine, s"doc-$i"))
        engine.refresh("test")
        val (docs, data, _) = published(index)
        docs shouldBe 3
        data.primaryTerm shouldBe Some(fixture.primaryTerm.get)
        data.localCheckpoint shouldBe 2
        data.maxSeqNo shouldBe 2
      finally engine.close()

  atest("a relocation's pre-flush commits and publishes everything indexed, leaving nothing uncommitted"):
    onShard(): (index, _, fixture) =>
      val engine = fixture.openEngine().asInstanceOf[AspenPrimaryEngine]
      try
        def committedCheckpoint =
          engine.getLastCommittedSegmentInfos.getUserData.get(SequenceNumbers.LOCAL_CHECKPOINT_KEY).toLong
        (0 until 5).foreach(i => fixture.index(engine, s"doc-$i"))
        committedCheckpoint should be < 4L
        engine.prepareForRelocation()
        committedCheckpoint shouldBe 4L
        engine.getProcessedLocalCheckpoint shouldBe 4L
        published(index)._1 shouldBe 5
      finally engine.close()

  /** The asks an engine made, in order: the copy asked and the callback for its answer */
  private final class Asks:
    val made = new ConcurrentLinkedQueue[(String, HoldBackAnswer => Unit)]()
    val ask: (String, HoldBackAnswer => Unit) => Unit = (copy, answer) => made.add((copy, answer)): Unit
    def copies: Seq[String] = made.asScala.toSeq.map(_._1)

  /** Has the one search copy of `engine`, whose asks are `asks`, consent to being held back */
  private def consent(engine: Engine, asks: Asks): Unit =
    engine.allowSearchIdleOptimization() shouldBe false
    asks.made.asScala.last._2(HoldBackAnswer.Consent)
    engine.allowSearchIdleOptimization() shouldBe true

  atest("a primary with a search copy allows search-idle only once it consents"):
    onShard(): (_, _, fixture) =>
      val asks = Asks()
      @volatile var copy = false
      val engine = fixture.openEngine(hasSearchCopy = () => copy, ask = asks.ask)
      try
        engine.allowSearchIdleOptimization() shouldBe true
        asks.copies shouldBe empty
        copy = true
        engine.allowSearchIdleOptimization() shouldBe false
        engine.allowSearchIdleOptimization() shouldBe false
        asks.copies shouldBe Seq("copy")
        asks.made.peek._2(HoldBackAnswer.Consent)
        engine.allowSearchIdleOptimization() shouldBe true
        asks.copies shouldBe Seq("copy")
        // Its last copy gone, the primary idles freely, and holds no consent for one that comes back
        copy = false
        engine.allowSearchIdleOptimization() shouldBe true
        copy = true
        engine.allowSearchIdleOptimization() shouldBe false
      finally engine.close()

  atest("a consent survives a publish"):
    onShard(): (index, _, fixture) =>
      val asks = Asks()
      val engine = fixture.openEngine(ask = asks.ask)
      try
        consent(engine, asks)
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        published(index)._1 shouldBe 1
        engine.allowSearchIdleOptimization() shouldBe true
        asks.copies should have size 1
      finally engine.close()

  atest("a primary of an index with an explicit refresh interval asks nobody"):
    val explicitInterval = Settings.builder().put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey, "5s").build()
    onShard(settings = explicitInterval): (_, _, fixture) =>
      val asks = Asks()
      val engine = fixture.openEngine(ask = asks.ask)
      try
        engine.allowSearchIdleOptimization() shouldBe false
        asks.copies shouldBe empty
      finally engine.close()

  atest("a shard missing from the cluster state never idles, asks nobody and announces what it publishes"):
    onShard(): (index, _, fixture) =>
      val asks = Asks()
      val announcements = Announcements()
      val send: AspenEngineFactory.Send = (_, term, version, done) =>
        announcements.announce(term, version)
        done()
      val factory = AspenEngineFactory(searchCopies = _ => None, send = send,
        ask = (_, copy, answer) => asks.ask(copy, answer))
      val engine = factory.newReadWriteEngine(fixture.config)
      try
        engine.recoverFromTranslog(new TranslogHandler(fixture.mapperService), Long.MaxValue)
        engine.allowSearchIdleOptimization() shouldBe false
        asks.copies shouldBe empty
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        val (docs, _, version) = published(index)
        docs shouldBe 1
        announcements.all.last shouldBe (1L, version)
      finally engine.close()

  atest("a wake drops the copy's consent, publishes, and answers the published point"):
    onShard(term = 2L): (index, _, fixture) =>
      val asks = Asks()
      val announcements = Announcements()
      val engine = fixture.openEngine(announce = announcements.announce, ask = asks.ask)
        .asInstanceOf[AspenPrimaryEngine]
      try
        consent(engine, asks)
        fixture.index(engine, "doc-0")
        val point = engine.wake("copy")
        (point.primaryTerm, point.version) shouldBe announcements.all.last
        val (docs, _, version) = published(index)
        docs shouldBe 1
        point shouldBe AspenPrimaryEngine.PublishedPoint(2L, version)
        engine.allowSearchIdleOptimization() shouldBe false
        asks.copies should have size 2
      finally engine.close()

  atest("a wake drops the copy's consent before it publishes, so a write the refresh misses is not held back"):
    onShard(): (_, _, fixture) =>
      val asks = Asks()
      val engine = fixture.openEngine(ask = asks.ask).asInstanceOf[AspenPrimaryEngine]
      try
        consent(engine, asks)
        fixture.index(engine, "doc-0")
        @volatile var idles = Option.empty[Boolean]
        engine.beforePublish = () => idles = Some(engine.allowSearchIdleOptimization())
        engine.wake("copy")
        idles shouldBe Some(false)
      finally engine.close()

  atest("a wake with nothing new answers the last published point"):
    onShard(): (index, _, fixture) =>
      val engine = fixture.openEngine().asInstanceOf[AspenPrimaryEngine]
      try
        fixture.index(engine, "doc-0")
        val first = engine.wake("copy")
        engine.wake("copy") shouldBe first
        first.version shouldBe published(index)._3
      finally engine.close()

  atest("a wake whose publish fails fails, and the next succeeds"):
    onShard(): (index, _, fixture) =>
      val engine = fixture.openEngine().asInstanceOf[AspenPrimaryEngine]
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        fixture.index(engine, "doc-1")
        @volatile var failed = false
        engine.beforePublish = () =>
          if !failed then
            failed = true
            throw new IOException("Aspen unreachable")
        intercept[IllegalStateException](engine.wake("copy"))
        assert(failed, "the publish never ran")
        published(index)._1 shouldBe 1
        val point = engine.wake("copy")
        val (docs, _, version) = published(index)
        docs shouldBe 2
        point.version shouldBe version
      finally engine.close()

  atest("nothing is published before translog recovery completes"):
    onShard(): (index, _, fixture) =>
      val first = fixture.openEngine()
      try
        (0 until 3).foreach(i => fixture.index(first, s"doc-$i"))
        first.refresh("test")
      finally first.close()
      published(index).take(2) shouldBe (3, CheckpointUserData.Decoded(2, 2, Some(1)))
      // The new engine's writer holds the last commit (no documents) until its translog is replayed
      fixture.primaryTerm.set(2)
      val engine = fixture.newEngine()
      try
        engine.refresh("before-recovery")
        published(index).take(2) shouldBe (3, CheckpointUserData.Decoded(2, 2, Some(1)))
        engine.recoverFromTranslog(new TranslogHandler(fixture.mapperService), Long.MaxValue)
        engine.refresh("after-recovery")
        val (docs, data, _) = published(index)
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

  // Announcements: each publish that succeeds tells the search replicas of the point's (primary term, version)

  /** The announcements an engine made, in order */
  private final class Announcements:
    val made = new ConcurrentLinkedQueue[(Long, Long)]()
    val announce: (Long, Long) => Unit = (term, version) => made.add((term, version)): Unit
    def all: Seq[(Long, Long)] = made.asScala.toSeq

  atest("each refresh that publishes announces the published point's term and version, once"):
    onShard(term = 2L): (index, _, fixture) =>
      val announcements = Announcements()
      val engine = fixture.openEngine(announce = announcements.announce)
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        fixture.index(engine, "doc-1")
        engine.refresh("test")
        val made = announcements.all
        made should have size 2
        made.map(_._1) shouldBe Seq(2L, 2L)
        made(1)._2 shouldBe published(index)._3
        made(0)._2 should be < made(1)._2
      finally engine.close()

  atest("a refresh with nothing new announces nothing"):
    onShard(): (_, _, fixture) =>
      val announcements = Announcements()
      val engine = fixture.openEngine(announce = announcements.announce)
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        announcements.all should have size 1
        engine.refresh("test")
        announcements.all should have size 1
      finally engine.close()

  atest("a primary without a search copy announces nothing"):
    onShard(): (index, _, fixture) =>
      val announcements = Announcements()
      val engine = fixture.openEngine(hasSearchCopy = () => false, announce = announcements.announce)
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        published(index)._1 shouldBe 1
        announcements.all shouldBe empty
      finally engine.close()

  atest("a failed publish announces nothing; its retry announces once it succeeds"):
    onShard(): (index, _, fixture) =>
      val announcements = Announcements()
      val engine = fixture.openEngine(announce = announcements.announce)
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        announcements.all should have size 1
        fixture.index(engine, "doc-1")
        @volatile var failed = false
        engine.asInstanceOf[AspenPrimaryEngine].beforePublish = () =>
          if !failed then
            failed = true
            throw new IOException("Aspen unreachable")
        engine.refresh("failing")
        assert(failed, "the publish never ran")
        announcements.all should have size 1
        val f = new PlainActionFuture[Engine.RefreshResult]()
        engine.maybeRefresh("scheduled", f)
        f.actionGet(30, TimeUnit.SECONDS)
        announcements.all should have size 2
        announcements.all.last._2 shouldBe published(index)._3
      finally engine.close()

  atest("an announcement that throws leaves the publish successful: no retry is pending"):
    onShard(): (index, _, fixture) =>
      // The fixture's announcer swallows a failing send, so the throw comes from the search-copy check, which the
      // engine runs with the announcement
      @volatile var throwing = false
      @volatile var calls = 0
      val hasSearchCopy = () =>
        if throwing then
          calls += 1
          throw new IllegalStateException("no cluster state")
        true
      val engine = fixture.openEngine(hasSearchCopy = hasSearchCopy).asInstanceOf[AspenPrimaryEngine]
      try
        fixture.index(engine, "doc-0")
        throwing = true
        engine.refresh("test")
        throwing = false
        calls shouldBe 1
        published(index)._1 shouldBe 1
        fixture.failures shouldBe empty
        engine.refreshNeeded() shouldBe false
        noException should be thrownBy engine.prepareForHandoff()
        published(index)._1 shouldBe 1
      finally engine.close()

  atest("the first publish, after translog recovery, is announced"):
    onShard(): (index, _, fixture) =>
      val announcements = Announcements()
      val engine = fixture.openEngine(announce = announcements.announce)
      try
        announcements.all shouldBe empty
        engine.refresh("test")
        announcements.all shouldBe Seq((fixture.primaryTerm.get, published(index)._3))
      finally engine.close()

  atest("a relocation's pre-flush whose publish fails refuses nothing; the hand-off refuses until a publish succeeds"):
    onShard(): (index, _, fixture) =>
      val engine = fixture.openEngine().asInstanceOf[AspenPrimaryEngine]
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        fixture.index(engine, "doc-1")
        @volatile var unreachable = true
        engine.beforePublish = () =>
          if unreachable then throw new IOException("Aspen unreachable")
        engine.prepareForRelocation()
        // Its commit holds doc-1, but its point is not published: a retry waits
        engine.refreshNeeded() shouldBe true
        fixture.failures shouldBe empty
        an[IllegalStateException] should be thrownBy engine.prepareForHandoff()
        unreachable = false
        engine.prepareForHandoff()
        published(index)._1 shouldBe 2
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

  // Warming: each refresh of searches' readers warms the segments it adds, through `AspenPrimaryEngine.Warm`

  /** Opens a bootstrapped shard's primary engine on a directory opened with `options`, warming through `warm`, and
    * runs `body` with the fixture and the engine
    */
  private def withPrimaryWarming(options: DirectoryOptions, warm: AspenPrimaryEngine.Warm, indexName: String = testName)
                                (body: (EngineFixture, AspenPrimaryEngine) => Unit): Future[Assertion] =
    for
      index <- newIndex(indexName)
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-primary-engine")
        val dir = AspenDirectory.open(index, options)(using executionContext)
        val fixture = EngineFixture(dir, pool, Translog.Durability.REQUEST)
        try
          fixture.bootstrap()
          val engine = fixture.openEngine(warm).asInstanceOf[AspenPrimaryEngine]
          try body(fixture, engine)
          finally Try(engine.close())
        finally
          fixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(dir.close())
    yield succeed

  private def segmentNames(reader: DirectoryReader): Set[String] =
    reader.leaves.asScala.map(_.reader).collect { case s: SegmentReader => s.getSegmentName }.toSet

  /** One call of a `RecordingWarm` */
  private final case class WarmCall(leavesAreSegmentReaders: Boolean, leavesInAspen: Boolean, segments: Set[String],
                                    previous: Option[Set[String]], options: PrewarmOptions,
                                    thread: String)

  /** A warm that records each call and the readers it was given */
  private final class RecordingWarm extends AspenPrimaryEngine.Warm:
    val calls = new ConcurrentLinkedQueue[WarmCall]()
    val readers = new ConcurrentLinkedQueue[DirectoryReader]()
    @volatile var failWith: Option[Throwable] = None
    /** Each call's previous reader's reference count, read once the call's hold is opened */
    val previousRefCounts = new ConcurrentLinkedQueue[Int]()
    /** Holds each call, once it is recorded, until it is opened; `entered` counts the calls recorded */
    @volatile var hold: Option[CountDownLatch] = None
    val entered = new Semaphore(0)

    override def apply(reader: DirectoryReader, previous: Option[DirectoryReader], options: PrewarmOptions): Unit =
      readers.add(reader)
      previous.foreach(readers.add)
      val leaves = reader.leaves.asScala.map(_.reader).toSeq
      calls.add(WarmCall(leaves.forall(_.isInstanceOf[SegmentReader]),
        leaves.collect { case s: SegmentReader => s }
          .forall(s => FilterDirectory.unwrap(s.directory()).isInstanceOf[AspenDirectory]),
        segmentNames(reader), previous.map(segmentNames), options, Thread.currentThread.getName))
      entered.release()
      hold.foreach(_.await(30, TimeUnit.SECONDS))
      previous.foreach(p => previousRefCounts.add(p.getRefCount))
      failWith.foreach(e => throw e)

    def all: Seq[WarmCall] = calls.asScala.toSeq

    /** Waits until `n` calls are recorded (the first warm runs in the background), failing after 10 s */
    def awaitCalls(n: Int): Seq[WarmCall] =
      val deadline = System.nanoTime() + 10.seconds.toNanos
      while calls.size < n && System.nanoTime() < deadline do Thread.sleep(10)
      withClue("warm calls recorded: ")(calls.size shouldBe n)
      all

  atest("the first refresh after recovery warms the whole index, unwrapped to segment readers, in the background"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      fixture.index(engine, "doc-1")
      engine.refresh("test")
      val call = warm.awaitCalls(1).head
      call.previous shouldBe None
      call.segments should not be empty
      call.leavesAreSegmentReaders shouldBe true
      call.leavesInAspen shouldBe true
      call.options shouldBe opts.prewarm
      call.thread should startWith("aspen-first-warm")

  atest("later refreshes warm against the previous reader, in the refresh"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      fixture.index(engine, "doc-1")
      engine.refresh("test")
      val calls = warm.awaitCalls(2)
      calls(1).previous shouldBe Some(calls(0).segments)
      calls(1).segments should not equal calls(0).segments
      calls(1).thread shouldBe Thread.currentThread.getName

  atest("a refresh that finds nothing new does not warm"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      engine.refresh("test")
      engine.refresh("test")
      warm.all should have size 1

  atest("refreshes during translog recovery do not warm"):
    onShard(): (_, _, fixture) =>
      val first = fixture.openEngine()
      try
        // Updates make the replay look versions up, which refreshes the internal reader part way
        (0 until 20).foreach(i => fixture.index(first, s"doc-$i", s"""{"v":1}"""))
        first.refresh("test")
        (0 until 20 by 2).foreach(i => fixture.index(first, s"doc-$i", s"""{"v":2}"""))
      finally first.close()
      fixture.primaryTerm.set(2)
      val warm = RecordingWarm()
      val engine = fixture.newEngine(warm).asInstanceOf[AspenPrimaryEngine]
      try
        engine.refresh("before-recovery")
        engine.recoverFromTranslog(new TranslogHandler(fixture.mapperService), Long.MaxValue)
        // The replay refreshes the internal reader part way, and the recovery ends with a flush: none of those warms.
        // The first search refresh afterwards warms the whole index
        warm.all shouldBe empty
        fixture.index(engine, "doc-new")
        engine.refresh("after-recovery")
        warm.awaitCalls(1).head.previous shouldBe None
      finally engine.close()

  atest("warming disabled warms nothing"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts.copy(prewarm = PrewarmOptions(maxBytes = 0)), warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      fixture.index(engine, "doc-1")
      engine.refresh("test")
      Thread.sleep(200)
      warm.all shouldBe empty

  atest("an internal refresh (a flush) does not warm; the next search refresh does"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.flush(false, true)
      Thread.sleep(200)
      warm.all shouldBe empty
      engine.refresh("test")
      warm.awaitCalls(1).head.previous shouldBe None

  atest("a failing warm fails the refresh and releases its readers"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      // Prewarm logs its own failures; what reaches the engine is AlreadyClosedException from a closing directory,
      // which InternalEngine treats as an assertion on an open engine, so another failure stands in for it here
      warm.failWith = Some(new IllegalStateException("injected warm failure"))
      fixture.index(engine, "doc-1")
      intercept[Exception](engine.refresh("test"))
      warm.failWith = None
      engine.close()
      all(warm.readers.asScala.map(_.getRefCount)) shouldBe 0

  /** The off-heap bytes a primary's refresh adds to the block cache, after indexing `docs` documents */
  private def cachedAfterRefresh(prewarm: PrewarmOptions, docs: Int): Future[Long] =
    val cache = new BlockCache(64L * 1024 * 1024, None, 1024)
    val options = opts.copy(blockCache = cache, blockSize = 1024, readAheadBlocks = 0, prewarm = prewarm)
    @volatile var used = 0L
    withPrimaryWarming(options, Prewarm.warm, s"$testName-${prewarm.maxBytes}"): (fixture, engine) =>
      // The first warm (of the whole index) runs in the background; the second, of the new segment, before the
      // refresh returns
      fixture.index(engine, "warm-doc-first")
      engine.refresh("test")
      Thread.sleep(500)
      val before = cache.memoryStats.used
      (0 until docs).foreach(i => fixture.index(engine, f"warm-doc-$i%010d"))
      engine.refresh("test")
      used = cache.memoryStats.used - before
    .map(_ => used)

  atest("a refresh fills the block cache with the new segment's warmed files"):
    for
      warmed <- cachedAfterRefresh(PrewarmOptions(), 500)
      cold <- cachedAfterRefresh(PrewarmOptions(maxBytes = 0), 500)
    yield
      withClue(s"cached bytes warmed $warmed, cold $cold: "):
        warmed should be > cold

  atest("the first warm runs in the background: the refresh, a close and the next engine's open do not wait for it"):
    val warm = RecordingWarm()
    val gate = new CountDownLatch(1)
    warm.hold = Some(gate)
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      try
        fixture.index(engine, "doc-0")
        val start = System.nanoTime()
        engine.refresh("test")
        (System.nanoTime() - start).nanos should be < 5.seconds
        withClue("the first warm started: ")(warm.entered.tryAcquire(10, TimeUnit.SECONDS) shouldBe true)
        // As a promotion's or hand-off's engine swap does: the old engine closes, a new one opens on the index
        engine.close()
        fixture.primaryTerm.set(2)
        val next = fixture.openEngine()
        try
          fixture.index(next, "doc-1")
          next.refresh("test")
        finally next.close()
        gate.getCount shouldBe 1
      finally gate.countDown()

  atest("closing the engine during a warm releases every reader"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      warm.entered.drainPermits()
      val gate = new CountDownLatch(1)
      warm.hold = Some(gate)
      fixture.index(engine, "doc-1")
      val refreshing = Future(blocking(Try(engine.refresh("test"))))(using ExecutionContext.global)
      withClue("the warm started: ")(warm.entered.tryAcquire(10, TimeUnit.SECONDS) shouldBe true)
      engine.close()
      gate.countDown()
      Await.ready(refreshing, 30.seconds)
      all(warm.readers.asScala.map(_.getRefCount)) shouldBe 0

  atest("closing the engine during the first, background warm releases every reader once it ends"):
    val warm = RecordingWarm()
    val gate = new CountDownLatch(1)
    warm.hold = Some(gate)
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      withClue("the first warm started: ")(warm.entered.tryAcquire(10, TimeUnit.SECONDS) shouldBe true)
      engine.close()
      gate.countDown()
      val deadline = System.nanoTime() + 10.seconds.toNanos
      while warm.readers.asScala.exists(_.getRefCount > 0) && System.nanoTime() < deadline do Thread.sleep(10)
      all(warm.readers.asScala.map(_.getRefCount)) shouldBe 0

  atest("the previous reader stays referenced through a warm, even as the engine fails"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      warm.entered.drainPermits()
      val gate = new CountDownLatch(1)
      warm.hold = Some(gate)
      fixture.index(engine, "doc-1")
      val refreshing = Future(blocking(Try(engine.refresh("test"))))(using ExecutionContext.global)
      withClue("the warm started: ")(warm.entered.tryAcquire(10, TimeUnit.SECONDS) shouldBe true)
      // Failing the engine closes its reader managers without waiting for the refresh, unlike close
      engine.failEngine("injected failure during a warm", new Exception("injected"))
      gate.countDown()
      Await.ready(refreshing, 30.seconds)
      warm.previousRefCounts.asScala.toSeq.map(_ > 0) shouldBe Seq(true)
      all(warm.readers.asScala.map(_.getRefCount)) shouldBe 0

  atest("an interrupted warm leaves the engine open and the thread interrupted"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      warm.failWith = Some(new InterruptedException("injected interrupt"))
      fixture.index(engine, "doc-1")
      val interrupted =
        try
          engine.refresh("test")
          Thread.interrupted()
        finally Thread.interrupted(): Unit
      warm.failWith = None
      interrupted shouldBe true
      fixture.failures shouldBe empty
      fixture.index(engine, "doc-2")
      engine.refresh("test")
      warm.awaitCalls(3)
      engine.close()
      all(warm.readers.asScala.map(_.getRefCount)) shouldBe 0

  atest("a hand-off's flush and refresh do not wait for a warm"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      warm.entered.drainPermits()
      val gate = new CountDownLatch(1)
      warm.hold = Some(gate)
      try
        fixture.index(engine, "doc-1")
        val handingOff = Future(blocking(engine.prepareForHandoff()))(using ExecutionContext.global)
        Await.result(handingOff, 10.seconds)
        withClue("a warm ran in the hand-off: ")(warm.entered.availablePermits shouldBe 0)
        // Searches' next refresh after an aborted hand-off warms what the hand-off brought
        gate.countDown()
        fixture.index(engine, "doc-2")
        engine.refresh("test")
        warm.awaitCalls(2)
      finally gate.countDown()

  atest("a relocation's pre-flush warms what it brings, as any refresh"):
    val warm = RecordingWarm()
    withPrimaryWarming(opts, warm): (fixture, engine) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      fixture.index(engine, "doc-1")
      engine.prepareForRelocation()
      warm.awaitCalls(2)
