package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenLogReader, DirectoryOptions, LogOptions}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.IndexSettings
import org.elasticsearch.index.engine.Engine
import org.elasticsearch.index.translog.Translog
import org.elasticsearch.threadpool.{TestThreadPool, ThreadPool}

import java.nio.file.Files
import java.util.concurrent.{CompletableFuture, TimeUnit}
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Try

/** Elasticsearch's `InternalEngine` over an Aspen store and translog, made by `AspenEngineFactory` */
class AspenEngineSuite extends AspenElasticsearchSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "aspen-engine")

  /** Runs `body` on a bootstrapped shard's directory, fixture and recovered engine, checks that the translog path was
    * never created, then closes them
    */
  private def onEngine[T](durability: Translog.Durability = Translog.Durability.REQUEST,
                          provider: AspenTranslogProvider = AspenTranslogProvider(),
                          settings: Settings = Settings.EMPTY)
                         (body: (AspenDirectory, EngineFixture, Engine) => T): Future[T] =
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        val pool = new TestThreadPool("aspen-engine")
        val fixture = EngineFixture(dir, pool, durability, provider, settings)
        try
          fixture.bootstrap()
          val engine = fixture.openEngine()
          try
            val result = body(dir, fixture, engine)
            assert(!Files.exists(fixture.shard.translogPath), "the engine created the local translog path")
            result
          finally Try(engine.close())
        finally
          fixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(dir.close())
    yield res

  /** The records of the translog log, decoded */
  private def records(dir: AspenDirectory): Seq[TranslogRecord] =
    val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
    val cursor = reader.read(reader.start)
    try cursor.map((_, bytes) => TranslogRecords.decode(bytes)).toVector
    finally cursor.close()

  atest("acknowledgements wait for durability"):
    // Each batch of the log lingers 2 s before it commits: an operation's batch is held back that long
    onEngine(Translog.Durability.ASYNC, AspenTranslogProvider(LogOptions(linger = 2.seconds))): (_, fixture, engine) =>
      val result = fixture.index(engine, "doc-0")
      // The engine's sync processor runs the sync on the thread that asks for it, as a write action's thread does
      val acknowledged = CompletableFuture.supplyAsync(() => fixture.sync(engine, result.getTranslogLocation))
      Thread.sleep(500)
      assert(!acknowledged.isDone, "acknowledged before the operation's batch was durable")
      engine.getPersistedLocalCheckpoint shouldBe -1
      acknowledged.get(30, TimeUnit.SECONDS)
      engine.getPersistedLocalCheckpoint shouldBe 0

  atest("a batched bulk is replayed and read back by row"):
    onEngine(): (dir, fixture, engine) =>
      val docs = (0 until 3).map(i => (s"doc-$i", s"""{"n":$i}"""))
      val results = fixture.indexBatch(engine, docs)
      results.map(_.getSeqNo) shouldBe Seq(0L, 1L, 2L)
      assert(records(dir).exists(_.isInstanceOf[BatchRecord]), "the bulk was not written as one batch record")
      docs.foreach((id, _) => assert(fixture.found(engine, id), s"$id not found"))
      engine.close()
      val reopened = fixture.openEngine()
      try
        reopened.getProcessedLocalCheckpoint shouldBe 2
        docs.map(_._1).filterNot(fixture.found(reopened, _)) shouldBe empty
      finally reopened.close()

  atest("a flush past the size threshold advances the generation and trims the log"):
    val settings = Settings.builder()
      .put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING.getKey, "1kb")
      .put(IndexSettings.INDEX_TRANSLOG_GENERATION_THRESHOLD_SIZE_SETTING.getKey, "1kb")
      .build()
    onEngine(settings = settings): (dir, fixture, engine) =>
      val before = engine.getTranslogLastWriteLocation.generation
      var i = 0
      while !engine.shouldPeriodicallyFlush() && i < 200 do
        fixture.index(engine, s"doc-$i", s"""{"pad":"${"x" * 100}"}""")
        i += 1
      assert(i > 1 && i < 200, s"the flush threshold was passed after $i operations")
      fixture.globalCheckpoint.set(engine.getPersistedLocalCheckpoint)
      engine.flush(false, true)
      assert(engine.getTranslogLastWriteLocation.generation > before, "the generation did not advance")
      engine.shouldPeriodicallyFlush() shouldBe false
      records(dir).collect { case OpRecord(o) => o } shouldBe empty

  atest("no file under the shard's translog path"):
    onEngine(): (_, fixture, engine) =>
      (0 until 5).foreach(i => fixture.index(engine, s"doc-$i"))
      fixture.globalCheckpoint.set(engine.getPersistedLocalCheckpoint)
      engine.flush(true, true)
      fixture.index(engine, "doc-5")
      engine.close()
      val reopened = fixture.openEngine()
      try
        assert(fixture.found(reopened, "doc-5"))
        Files.exists(fixture.shard.translogPath) shouldBe false
      finally reopened.close()
