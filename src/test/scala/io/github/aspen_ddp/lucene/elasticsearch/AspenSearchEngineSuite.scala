package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions}
import org.apache.lucene.search.ReferenceManager
import org.apache.lucene.store.{AlreadyClosedException, FilterDirectory, Lock}
import org.elasticsearch.action.support.PlainActionFuture
import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.admin.indices.forcemerge.ForceMergeRequest
import org.elasticsearch.index.engine.{Engine, TranslogHandler}
import org.elasticsearch.index.translog.Translog
import org.elasticsearch.threadpool.{TestThreadPool, ThreadPool}

import java.io.IOException
import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue, ExecutionException, Semaphore, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Await, ExecutionContext, Future, blocking}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Try, Using}

/** `AspenSearchEngine`: a search replica's engine, reading the primary's Aspen index in place through its own
  * directory
  */
class AspenSearchEngineSuite extends AspenElasticsearchSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "aspen-search-engine")

  private def open(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, opts)(using executionContext)

  /** A replica's directory over `aspen`, recording the name of every lock obtained through it */
  private final class Recording(aspen: AspenDirectory) extends FilterDirectory(aspen):
    val locks = new ConcurrentLinkedQueue[String]()

    override def obtainLock(name: String): Lock =
      locks.add(name)
      in.obtainLock(name)

  /** The primary's side and the replica's: each a fixture over its own directory of one Aspen index */
  private final case class Pair(index: AspenIndex, primary: EngineFixture, replicaAspen: AspenDirectory,
                                replicaDir: Recording, replica: EngineFixture)

  /** Runs `body` with a bootstrapped primary shard and a replica's fixture over a second directory of its index (the
    * primary's engine is the test's to open), then closes them
    */
  private def onPair[T](body: Pair => T): Future[T] =
    for
      index <- newIndex()
      res <- blockingly:
        val primaryDir = open(index)
        val replicaAspen = open(index)
        val replicaDir = new Recording(replicaAspen)
        val pool = new TestThreadPool("aspen-search-engine")
        val primary = EngineFixture(primaryDir, pool, Translog.Durability.REQUEST)
        val replica = EngineFixture(replicaDir, pool, Translog.Durability.REQUEST)
        try
          primary.bootstrap()
          body(Pair(index, primary, replicaAspen, replicaDir, replica))
        finally
          primary.close()
          replica.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(replicaAspen.close())
          Try(primaryDir.close())
    yield res

  /** How many live documents `engine`'s searcher shows */
  private def count(engine: Engine): Int =
    Using.resource(engine.acquireSearcher("count"))(_.getIndexReader.numDocs)

  /** Indexes `ids` on the primary engine and refreshes it, which publishes */
  private def indexAndRefresh(fixture: EngineFixture, engine: Engine, ids: Seq[String]): Unit =
    ids.foreach(id => fixture.index(engine, id))
    engine.refresh("test")

  private def docs(from: Int, until: Int): Seq[String] = (from until until).map(i => s"doc-$i")

  private def maybeRefresh(engine: Engine): Engine.RefreshResult =
    val f = new PlainActionFuture[Engine.RefreshResult]()
    engine.maybeRefresh("test", f)
    f.actionGet(30, TimeUnit.SECONDS)

  /** A term-and-generation listener as a future, running `onCompletion` as it completes */
  private def listen(engine: Engine, term: Long, onCompletion: () => Unit = () => ())
    : CompletableFuture[java.lang.Long] =
    val f = new CompletableFuture[java.lang.Long]()
    engine.addPrimaryTermAndGenerationListener(term, 0L, ActionListener.wrap(
      g =>
        onCompletion()
        f.complete(g): Unit,
      e => f.completeExceptionally(e): Unit))
    f

  /** Waits until `p` holds, for at most `timeout` */
  private def waitUntil(timeout: FiniteDuration)(p: => Boolean): Unit =
    val deadline = timeout.fromNow
    while !p do
      if deadline.isOverdue() then throw new AssertionError(s"condition not met within $timeout")
      Thread.sleep(10)

  atest("the search engine shows the primary's published point"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 5))
        val search = p.replica.newSearchEngine()
        try
          search shouldBe an[AspenSearchEngine]
          count(search) shouldBe 5
          search.getProcessedLocalCheckpoint shouldBe 4
          search.getMaxSeqNo shouldBe 4
          search.getSeqNoStats(3).getGlobalCheckpoint shouldBe 3
          search.getLastSyncedGlobalCheckpoint shouldBe 4
          search.getTranslogStats.estimatedNumberOfOperations shouldBe 0
          search.refreshNeeded() shouldBe true
        finally search.close()
      finally primary.close()

  atest("maybeRefresh polls Aspen"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 5))
        val search = p.replica.newSearchEngine()
        try
          count(search) shouldBe 5
          indexAndRefresh(p.primary, primary, docs(5, 7))
          count(search) shouldBe 5
          val result = maybeRefresh(search)
          result.refreshed shouldBe true
          result.primaryTerm shouldBe 1
          count(search) shouldBe 7
          search.getProcessedLocalCheckpoint shouldBe 6
          maybeRefresh(search).refreshed shouldBe false
        finally search.close()
      finally primary.close()

  atest("a get is answered from the shown point"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        try
          p.replica.found(search, "doc-0") shouldBe true
          p.primary.index(primary, "doc-1")
          p.replica.found(search, "doc-1") shouldBe false
          primary.refresh("test")
          p.replica.found(search, "doc-1") shouldBe false
          search.refresh("test")
          p.replica.found(search, "doc-1") shouldBe true
        finally search.close()
      finally primary.close()

  atest("a term-and-generation listener completes only from a refresh begun after it was added"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 5))
        val gate = new Semaphore(0)
        @volatile var gating = false
        val search = p.replica.newSearchEngine(_ => if gating then gate.acquire())
        try
          indexAndRefresh(p.primary, primary, docs(5, 6))
          gating = true
          // A refresh in flight: it has opened the 6-document point and is held while it warms it
          val inFlight = Future(blocking(search.refresh("in-flight")))(using ExecutionContext.global)
          waitUntil(30.seconds)(gate.hasQueuedThreads)
          indexAndRefresh(p.primary, primary, docs(6, 7))
          val shownAtCompletion = new AtomicInteger(-1)
          val done = listen(search, 1L, () => shownAtCompletion.set(count(search)))
          gate.release()
          Await.result(inFlight, 30.seconds)
          count(search) shouldBe 6
          done.isDone shouldBe false
          // The listener's own refresh, begun after it, opens the 7-document point
          waitUntil(30.seconds)(gate.hasQueuedThreads)
          done.isDone shouldBe false
          gate.release()
          val generation = done.get(30, TimeUnit.SECONDS)
          shownAtCompletion.get shouldBe 7
          generation.longValue shouldBe search.refresh("again").generation
        finally
          gating = false
          gate.release(10)
          search.close()
      finally primary.close()

  atest("a listener for a higher term waits for that term's point"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        try
          listen(search, 1L).get(30, TimeUnit.SECONDS)
          val higher = listen(search, 2L)
          search.refresh("test")
          Thread.sleep(200)
          higher.isDone shouldBe false
          // The primary's term rises (as a new primary's would); its next point carries it
          p.primary.primaryTerm.set(2L)
          indexAndRefresh(p.primary, primary, docs(1, 2))
          search.refresh("test")
          higher.get(30, TimeUnit.SECONDS)
          count(search) shouldBe 2
        finally search.close()
      finally primary.close()

  atest("a listener for a term not yet shown is retried and completes once the term appears, with no new listener"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        try
          val begun = new AtomicInteger()
          search.asInstanceOf[AspenSearchEngine].beforeAspenRefresh = () => begun.incrementAndGet(): Unit
          val higher = listen(search, 2L)
          // The listener's own refresh succeeds but shows term 1
          waitUntil(30.seconds)(begun.get >= 1)
          Thread.sleep(100)
          higher.isDone shouldBe false
          // The new primary publishes at term 2; nothing refreshes the replica but its waiting listener's retries
          p.primary.primaryTerm.set(2L)
          indexAndRefresh(p.primary, primary, docs(1, 2))
          higher.get(30, TimeUnit.SECONDS)
          count(search) shouldBe 2
        finally search.close()
      finally primary.close()

  atest("listeners added while a refresh is held queue at most one more refresh, and all complete"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        val gate = new Semaphore(0)
        @volatile var gating = true
        try
          val begun = new AtomicInteger()
          search.asInstanceOf[AspenSearchEngine].beforeAspenRefresh = () =>
            begun.incrementAndGet()
            if gating then gate.acquire()
          val held = Future(blocking(search.refresh("held")))(using ExecutionContext.global)
          waitUntil(30.seconds)(gate.hasQueuedThreads)
          val n = 16
          val listeners = (0 until n).map(_ => listen(search, 1L))
          Thread.sleep(200)
          listeners.exists(_.isDone) shouldBe false
          gating = false
          gate.release()
          Await.result(held, 30.seconds)
          listeners.foreach(_.get(30, TimeUnit.SECONDS))
          Thread.sleep(200)
          // The held refresh, then the one listener-driven refresh that covers all n
          begun.get shouldBe 2
        finally
          gating = false
          gate.release(100)
          search.close()
      finally primary.close()

  atest("a shown point whose state cannot be read still runs the refresh's later listeners"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val told = new AtomicInteger()
        val external = new ReferenceManager.RefreshListener:
          override def beforeRefresh(): Unit = ()
          override def afterRefresh(didRefresh: Boolean): Unit = if didRefresh then told.incrementAndGet(): Unit
        val search = p.replica.newSearchEngine(refreshListeners = Seq(external))
        try
          indexAndRefresh(p.primary, primary, docs(1, 2))
          // As malformed user data would: reading the new point's state fails
          search.asInstanceOf[AspenSearchEngine].beforeShownRead = () => throw new IllegalArgumentException("malformed")
          search.refresh("test").refreshed shouldBe true
          told.get shouldBe 1
          count(search) shouldBe 2
        finally search.close()
      finally primary.close()

  atest("listeners still waiting fail when the engine closes"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        val waiting = listen(search, 5L)
        search.refresh("test")
        waiting.isDone shouldBe false
        search.close()
        val e = intercept[ExecutionException](waiting.get(30, TimeUnit.SECONDS))
        e.getCause shouldBe an[AlreadyClosedException]
        val late = intercept[ExecutionException](listen(search, 1L).get(30, TimeUnit.SECONDS))
        late.getCause shouldBe an[AlreadyClosedException]
      finally primary.close()

  atest("Aspen unreachable keeps the shown reader"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 3))
        val search = p.replica.newSearchEngine()
        try
          indexAndRefresh(p.primary, primary, docs(3, 5))
          val failed = new AtomicInteger()
          search.asInstanceOf[AspenSearchEngine].beforeAspenRefresh = () =>
            if failed.getAndIncrement() == 0 then throw new IOException("Aspen unreachable")
          maybeRefresh(search).refreshed shouldBe false
          failed.get shouldBe 1
          count(search) shouldBe 3
          search.getProcessedLocalCheckpoint shouldBe 2
          p.replica.failures shouldBe empty
          maybeRefresh(search).refreshed shouldBe true
          count(search) shouldBe 5
        finally search.close()
      finally primary.close()

  atest("the search engine never obtains write.lock nor sets a lock token"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 2))
        val search = p.replica.newSearchEngine()
        try
          indexAndRefresh(p.primary, primary, docs(2, 4))
          search.refresh("test")
          maybeRefresh(search)
          search.flush(true, true)
          count(search) shouldBe 4
        finally search.close()
        p.replicaDir.locks.asScala shouldBe empty
        p.replicaAspen.lockToken shouldBe 0
      finally primary.close()

  atest("each last write location is above every one before, so only a refresh begun after it covers it"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        val search = p.replica.newSearchEngine()
        try
          val locations = (0 until 3).map(_ => search.getTranslogLastWriteLocation)
          locations.sliding(2).forall(pair => pair(0).compareTo(pair(1)) < 0) shouldBe true
        finally search.close()
      finally primary.close()

  atest("writes and flushes are refused"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 2))
        val search = p.replica.newSearchEngine()
        try
          val generation = p.replica.shard.store.readLastCommittedSegmentsInfo().getGeneration
          intercept[UnsupportedOperationException](p.replica.index(search, "doc-9"))
          search.flush(true, true)
          p.replica.shard.store.readLastCommittedSegmentsInfo().getGeneration shouldBe generation
          count(search) shouldBe 2
        finally search.close()
      finally primary.close()

  atest("segments are reported"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 3))
        val search = p.replica.newSearchEngine()
        try
          search.segments().asScala should not be empty
          search.segments(false, false).asScala.map(_.getNumDocs).sum shouldBe 3
        finally search.close()
      finally primary.close()

  atest("a force merge on a search replica is a no-op: it shows the merged segments at its next refresh"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        (0 until 3).foreach(i => indexAndRefresh(p.primary, primary, docs(i, i + 1)))
        val search = p.replica.newSearchEngine()
        try
          def leaves = Using.resource(search.acquireSearcher("leaves"))(_.getIndexReader.leaves.size)
          leaves shouldBe 3
          search.forceMerge(true, 1, false, "merge")
          leaves shouldBe 3
          search.forceMerge(true, ForceMergeRequest.Defaults.MAX_NUM_SEGMENTS, true, "expunge")
          p.primary.globalCheckpoint.set(primary.getPersistedLocalCheckpoint)
          primary.forceMerge(true, 1, false, "merge")
          search.refresh("test")
          leaves shouldBe 1
          count(search) shouldBe 3
        finally search.close()
      finally primary.close()

  atest("a replica opened before any NRT point shows the newest commit"):
    onPair: p =>
      val primary = p.primary.newEngine()
      try
        // Every publish fails, so the primary's commit is all there is
        primary.asInstanceOf[AspenPrimaryEngine].beforePublish = () => throw new IOException("no publishing")
        primary.recoverFromTranslog(new TranslogHandler(p.primary.mapperService), Long.MaxValue)
        docs(0, 3).foreach(id => p.primary.index(primary, id))
        p.primary.globalCheckpoint.set(primary.getPersistedLocalCheckpoint)
        primary.flush(true, true)
        val commit = p.primary.shard.store.readLastCommittedSegmentsInfo()
        val search = p.replica.newSearchEngine()
        try
          count(search) shouldBe 3
          search.getProcessedLocalCheckpoint shouldBe 2
          search.getLastCommittedSegmentInfos.getGeneration shouldBe commit.getGeneration
          search.refresh("test").generation shouldBe commit.getGeneration
          listen(search, 1L).get(30, TimeUnit.SECONDS).longValue shouldBe commit.getGeneration
        finally search.close()
      finally primary.close()
