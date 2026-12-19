package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions}
import org.apache.lucene.index.DirectoryReader
import org.apache.lucene.store.{AlreadyClosedException, LockObtainFailedException}
import org.elasticsearch.action.support.TransportActions
import org.elasticsearch.common.bytes.BytesArray
import org.elasticsearch.common.lucene.uid.Versions
import org.elasticsearch.index.VersionType
import org.elasticsearch.index.engine.Engine
import org.elasticsearch.index.mapper.{SourceToParse, Uid}
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.index.shard.IndexShard
import org.elasticsearch.index.translog.Translog
import org.elasticsearch.threadpool.{TestThreadPool, ThreadPool}
import org.elasticsearch.xcontent.XContentType

import java.io.IOException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.{Try, Using}

/** The engine swap of a handed-off primary: `AspenHandoffs` marks the shard's store, `AspenEngineFactory` then gives it
  * an `AspenSearchEngine`, `AspenPrimaryEngine.prepareForEngineReset` flushes and publishes first, and closing the old
  * engine releases `write.lock`, which `AspenHandoffs.confirmReleased` confirms
  */
class AspenEngineSwapSuite extends AspenElasticsearchSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "aspen-engine-swap")

  private def open(index: AspenIndex, lockWait: FiniteDuration = Duration.Zero): AspenDirectory =
    AspenDirectory.open(index, opts.copy(lockWait = lockWait))(using executionContext)

  /** Makes `dir`'s next lock release fail with an `IOException` as a release that never reached Aspen does: through
    * lucene-aspen's own test hook, so the directory is left exactly as a real failed release leaves it (the lock no
    * longer held by the directory, its fence still owned by the directory's instance, unreleased in Aspen)
    */
  private def failNextRelease(dir: AspenDirectory): Unit =
    val armed = new AtomicBoolean(true)
    dir.beforeLockRelease = () =>
      if armed.compareAndSet(true, false) then
        throw new IOException("releasing write.lock failed")

  /** Runs `body` with the index, the shard's directory and a bootstrapped shard's fixture over it, then closes them and
    * forgets the store's mark
    */
  private def onShard[T](body: (AspenIndex, AspenDirectory, EngineFixture) => T): Future[T] =
    for
      index <- newIndex()
      res <- blockingly:
        val aspen = open(index)
        val pool = new TestThreadPool("aspen-engine-swap")
        val fixture = EngineFixture(aspen, pool, Translog.Durability.REQUEST)
        try
          fixture.bootstrap()
          body(index, aspen, fixture)
        finally
          AspenHandoffs.clear(fixture.shard.store)
          fixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(aspen.close())
    yield res

  /** How many live documents `engine`'s searcher shows */
  private def count(engine: Engine): Int =
    Using.resource(engine.acquireSearcher("count"))(_.getIndexReader.numDocs)

  /** An index operation for `id`, as `IndexShard` prepares one on a primary */
  private def indexOp(fixture: EngineFixture, id: String): Engine.Index =
    IndexShard.prepareIndex(fixture.mapperService, new SourceToParse(id, new BytesArray("{}"), XContentType.JSON),
      SequenceNumbers.UNASSIGNED_SEQ_NO, fixture.primaryTerm.get, Versions.MATCH_ANY, VersionType.INTERNAL,
      Engine.Operation.Origin.PRIMARY, -1L, false, SequenceNumbers.UNASSIGNED_SEQ_NO, 0L, System.nanoTime())

  /** Hands the shard's primary engine off: prepares it for the hand-off, marks the store, then does what
    * `IndexShard.resetEngine` does (prepares it for the reset, opens the marked store's new engine through the
    * factory, then closes the old one). Returns the new engine
    */
  private def swap(fixture: EngineFixture, old: Engine): Engine =
    old.asInstanceOf[AspenPrimaryEngine].prepareForHandoff()
    AspenHandoffs.mark(fixture.shard.store)
    old.prepareForEngineReset()
    val engine = AspenEngineFactory().newReadWriteEngine(fixture.config)
    old.close()
    engine

  atest("a marked store's factory gives a search engine"):
    onShard: (_, _, fixture) =>
      val primary = fixture.openEngine()
      try assert(primary.isInstanceOf[AspenPrimaryEngine], s"the factory made a ${primary.getClass.getName}")
      finally primary.close()
      AspenHandoffs.mark(fixture.shard.store)
      AspenHandoffs.isMarked(fixture.shard.store) shouldBe true
      val search = AspenEngineFactory().newReadWriteEngine(fixture.config)
      try assert(search.isInstanceOf[AspenSearchEngine], s"the factory made a ${search.getClass.getName}")
      finally search.close()
      AspenHandoffs.clear(fixture.shard.store)
      AspenHandoffs.isMarked(fixture.shard.store) shouldBe false

  atest("prepareForEngineReset flushes and publishes"):
    onShard: (index, _, fixture) =>
      val primary = fixture.openEngine()
      (0 until 3).foreach(i => fixture.index(primary, s"doc-$i"))
      val engine = swap(fixture, primary)
      try
        assert(engine.isInstanceOf[AspenSearchEngine], s"the factory made a ${engine.getClass.getName}")
        count(engine) shouldBe 3
        // A search engine on another directory of the index sees them too: they were published
        val other = open(index)
        try
          Using.resource(EngineFixture(other, fixture.threadPool, Translog.Durability.REQUEST)): replica =>
            val search = new AspenSearchEngine(replica.searchConfig())
            try count(search) shouldBe 3
            finally search.close()
        finally other.close()
        // And the last commit holds them
        val commit = CheckpointUserData.decode(fixture.shard.store.readLastCommittedSegmentsInfo().getUserData)
        commit.localCheckpoint shouldBe 2
        Using.resource(DirectoryReader.open(fixture.shard.store.directory()))(_.numDocs) shouldBe 3
      finally engine.close()

  atest("prepareForHandoff refuses while a publish retry is pending, and the primary keeps its writer"):
    onShard: (_, _, fixture) =>
      val engine = fixture.openEngine()
      try
        fixture.index(engine, "doc-0")
        engine.refresh("test")
        fixture.index(engine, "doc-1")
        val primary = engine.asInstanceOf[AspenPrimaryEngine]
        @volatile var failing = true
        primary.beforePublish = () =>
          if failing then throw new IOException("Aspen unreachable")
        engine.refresh("failing")
        engine.refreshNeeded() shouldBe true
        val e = intercept[IllegalStateException](primary.prepareForHandoff())
        assert(e.getMessage.startsWith("cannot hand off: "), e.getMessage)
        // An abort before the swap: the engine is not failed, and still takes writes
        fixture.failures shouldBe empty
        fixture.index(engine, "doc-2")
        // resetEngine's backstop refuses too (Elasticsearch would fail the shard for it)
        intercept[IllegalStateException](engine.prepareForEngineReset())
        fixture.failures shouldBe empty
        // Once Aspen answers again, the hand-off can go ahead
        failing = false
        primary.prepareForHandoff()
        engine.refreshNeeded() shouldBe false
        count(engine) shouldBe 3
      finally engine.close()

  atest("closing the old engine releases write.lock for an equal token"):
    onShard: (index, _, fixture) =>
      val engine = swap(fixture, fixture.openEngine())
      try
        val target = open(index, lockWait = 30.seconds)
        try
          target.setLockToken(fixture.primaryTerm.get)
          val start = System.nanoTime()
          target.obtainLock(AspenDirectory.WriteLock).close()
          val elapsed = (System.nanoTime() - start).nanos
          assert(elapsed < 1.second, s"taking the released write.lock took $elapsed")
        finally target.close()
      finally engine.close()

  atest("confirmReleased frees write.lock for another directory, and frees it again after a failed release"):
    onShard: (index, aspen, fixture) =>
      val engine = swap(fixture, fixture.openEngine())
      try
        val other = open(index)
        try
          other.setLockToken(fixture.primaryTerm.get)
          AspenHandoffs.confirmReleased(fixture.shard.store)
          // Released: another directory takes it at once, never waiting (lockWait 0)
          other.obtainLock(AspenDirectory.WriteLock).close()
          failNextRelease(aspen)
          intercept[IOException](AspenHandoffs.confirmReleased(fixture.shard.store))
          // The failed release left the fence owned by the shard's directory: another directory cannot take it
          intercept[LockObtainFailedException](other.obtainLock(AspenDirectory.WriteLock))
          // The shard's directory takes its own unreleased fence again at once, and this time releases it
          AspenHandoffs.confirmReleased(fixture.shard.store)
          noException should be thrownBy other.obtainLock(AspenDirectory.WriteLock).close()
        finally other.close()
      finally engine.close()

  atest("a marked primary still takes writes until its engine is reset"):
    onShard: (_, _, fixture) =>
      val primary = fixture.openEngine()
      fixture.index(primary, "doc-0")
      // Marked, not yet reset: the mark only chooses the next engine the factory makes
      AspenHandoffs.mark(fixture.shard.store)
      fixture.index(primary, "doc-1")
      primary.delete(new Engine.Delete("doc-0", Uid.encodeId("doc-0"), fixture.primaryTerm.get))
      fixture.failures shouldBe empty
      primary.refresh("test")
      count(primary) shouldBe 1
      val engine = swap(fixture, primary)
      try
        engine shouldBe a[AspenSearchEngine]
        count(engine) shouldBe 1
      finally engine.close()

  atest("a marked store's search engine rejects writes as shard-not-available"):
    onShard: (_, _, fixture) =>
      val engine = swap(fixture, fixture.openEngine())
      try
        val e = intercept[AlreadyClosedException](engine.index(indexOp(fixture, "doc-0")))
        TransportActions.isShardNotAvailableException(e) shouldBe true
        val d = intercept[AlreadyClosedException](engine.delete(
          new Engine.Delete("doc-0", Uid.encodeId("doc-0"), fixture.primaryTerm.get)))
        TransportActions.isShardNotAvailableException(d) shouldBe true
        val n = intercept[AlreadyClosedException](engine.noOp(new Engine.NoOp(SequenceNumbers.UNASSIGNED_SEQ_NO,
          fixture.primaryTerm.get, Engine.Operation.Origin.PRIMARY, System.nanoTime(), "test")))
        TransportActions.isShardNotAvailableException(n) shouldBe true
      finally engine.close()
      // A search replica's engine (an unmarked store, not promotable) still refuses operations as before
      AspenHandoffs.clear(fixture.shard.store)
      val replica = fixture.newSearchEngine()
      try
        intercept[UnsupportedOperationException](replica.index(indexOp(fixture, "doc-1")))
        succeed
      finally replica.close()
