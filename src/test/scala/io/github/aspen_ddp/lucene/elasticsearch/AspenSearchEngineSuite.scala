package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenPrimaryEngine.PublishedPoint
import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, AspenNrtReaderManager, DirectoryOptions}
import org.apache.lucene.search.ReferenceManager
import org.apache.lucene.store.{AlreadyClosedException, FilterDirectory, Lock}
import org.elasticsearch.action.support.PlainActionFuture
import org.elasticsearch.action.{ActionListener, NoShardAvailableActionException}
import org.elasticsearch.action.admin.indices.forcemerge.ForceMergeRequest
import org.apache.logging.log4j.LogManager
import org.apache.lucene.index.CorruptIndexException
import org.elasticsearch.common.metrics.MeanMetric
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.common.util.concurrent.ThreadContext
import org.elasticsearch.index.shard.{IndexShardState, RefreshListeners, ShardId, ShardNotInPrimaryModeException}
import org.elasticsearch.index.store.Store
import org.elasticsearch.index.engine.{Engine, EngineException, TranslogHandler}
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.index.translog.Translog
import org.elasticsearch.threadpool.{TestThreadPool, ThreadPool}
import org.elasticsearch.transport.{ActionNotFoundTransportException, NodeDisconnectedException,
  RemoteTransportException}

import java.io.IOException
import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue, CountDownLatch, ExecutionException, Semaphore,
  TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.{Await, ExecutionContext, Future, Promise, blocking}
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

  /** A replica's directory over `aspen`, recording the name of every lock obtained through it, and failing its next
    * listing once `failNextListing` is set
    */
  private final class Recording(aspen: AspenDirectory) extends FilterDirectory(aspen):
    val locks = new ConcurrentLinkedQueue[String]()
    val failNextListing = new AtomicBoolean()

    override def listAll(): Array[String] =
      if failNextListing.getAndSet(false) then throw new IOException("simulated listing failure")
      in.listAll()

    override def obtainLock(name: String): Lock =
      locks.add(name)
      in.obtainLock(name)

  /** The primary's side and the replica's: each a fixture over its own directory of one Aspen index */
  private final case class Pair(index: AspenIndex, primary: EngineFixture, replicaAspen: AspenDirectory,
                                replicaDir: Recording, replica: EngineFixture)

  /** Runs `body` with a bootstrapped primary shard and a replica's fixture over a second directory of its index (the
    * primary's engine is the test's to open), then closes them
    */
  private def onPair[T](body: Pair => T): Future[T] = onPairWith(Settings.EMPTY)(body)

  /** As `onPair`, the replica's fixture with index settings `replicaSettings` */
  private def onPairWith[T](replicaSettings: Settings)(body: Pair => T): Future[T] =
    for
      index <- newIndex()
      res <- blockingly:
        val primaryDir = open(index)
        val replicaAspen = open(index)
        val replicaDir = new Recording(replicaAspen)
        val pool = new TestThreadPool("aspen-search-engine")
        val primary = EngineFixture(primaryDir, pool, Translog.Durability.REQUEST)
        val replica = EngineFixture(replicaDir, pool, Translog.Durability.REQUEST, settings = replicaSettings)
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

  /** The primary term and `SegmentInfos` version of the point a reader on another directory of `index` shows: what
    * the primary announces after publishing it
    */
  private def publishedPoint(index: AspenIndex): (Long, Long) =
    val dir = open(index)
    try
      val manager = new AspenNrtReaderManager(dir)
      try
        val reader = manager.acquire()
        try
          val infos = AspenNrtReaderManager.segmentInfos(reader)
          (CheckpointUserData.decode(infos.getUserData).primaryTerm.get, infos.getVersion)
        finally manager.release(reader)
      finally manager.close()
    finally dir.close()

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
          // It has just polled, and nothing is announced
          search.refreshNeeded() shouldBe false
        finally search.close()
      finally primary.close()

  atest("a flush listener completes at once: a wait_for write may meet the engine a hand-off left its primary with"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        val listener = new PlainActionFuture[java.lang.Long]()
        try
          search.addFlushListener(search.getTranslogLastWriteLocation, listener)
          assert(listener.isDone, "the listener waits")
          listener.actionGet().longValue shouldBe search.getLastCommittedSegmentInfos.getGeneration
        finally search.close()
        val closed = new PlainActionFuture[java.lang.Long]()
        search.addFlushListener(null, closed)
        intercept[AlreadyClosedException](closed.actionGet(TestCluster.timeValue(10.seconds)))
        succeed
      finally primary.close()

  /** The maximum sequence number `ref`'s commit holds */
  private def maxSeqNoOf(ref: Engine.IndexCommitRef): Long =
    ref.getIndexCommit.getUserData.get(SequenceNumbers.MAX_SEQ_NO).toLong

  /** Flushes `primary` as the plugin's flush action does; its last commit's generation */
  private def flush(primary: Engine): Long =
    primary.flush(false, true)
    primary.getLastCommittedSegmentInfos.getGeneration

  atest("acquireLastIndexCommit(true) returns a commit holding the primary's unflushed operations"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        val search = p.replica.newSearchEngine(flushPrimary = _ => Future.successful(flush(primary)))
        try
          // Never refreshed: neither the replica's shown point nor any commit holds them
          docs(0, 5).foreach(id => p.primary.index(primary, id))
          search.getMaxSeqNo should be < 4L
          Using.resource(search.acquireLastIndexCommit(true)): ref =>
            maxSeqNoOf(ref) shouldBe 4
          search.getMaxSeqNo shouldBe 4
        finally search.close()
      finally primary.close()

  atest("the engine's commit stats are those of the commit acquireLastIndexCommit(true) returned"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        val search = p.replica.newSearchEngine(flushPrimary = _ => Future.successful(flush(primary)))
        try
          docs(0, 5).foreach(id => p.primary.index(primary, id))
          // The refresh that shows the flushed point fails to read its commit, and keeps the previous one
          search.asInstanceOf[AspenSearchEngine].beforeShownRead = () => p.replicaDir.failNextListing.set(true)
          Using.resource(search.acquireLastIndexCommit(true)): ref =>
            search.commitStats().getGeneration shouldBe ref.getIndexCommit.getGeneration
          p.replicaDir.failNextListing.get shouldBe false
        finally search.close()
      finally primary.close()

  test("the time limit's message says whether the commit or the operations it holds did not show"):
    AspenSearchEngine.notShown(7, newest = 6, commitMaxSeqNo = 9, shownMaxSeqNo = 9, 2.minutes) should
      (include("generation 7") and include("the newest is 6"))
    AspenSearchEngine.notShown(7, newest = 7, commitMaxSeqNo = 9, shownMaxSeqNo = 4, 2.minutes) should
      (include("generation 7") and include("up to 9") and include("up to 4") and not include "newest")

  atest("acquireLastIndexCommit(false) asks for no flush"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        val asked = new AtomicInteger()
        val search = p.replica.newSearchEngine(flushPrimary = _ =>
          asked.incrementAndGet()
          Future.successful(flush(primary)))
        try
          search.acquireLastIndexCommit(false).close()
          asked.get shouldBe 0
        finally search.close()
      finally primary.close()

  atest("a failed flush of the primary fails acquireLastIndexCommit(true), releasing the store"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        val search = p.replica.newSearchEngine(flushPrimary = _ => Future.failed(new IOException("no primary")))
        try
          val refs = p.replica.shard.store.refCount
          val e = intercept[EngineException](search.acquireLastIndexCommit(true))
          e.getCause.getMessage shouldBe "no primary"
          p.replica.shard.store.refCount shouldBe refs
        finally search.close()
      finally primary.close()

  atest("acquireLastIndexCommit(true) asks again while the shard has no started primary"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        val shardId = p.replica.shard.shardId
        val refusals = Iterator[Exception](new NoShardAvailableActionException(shardId),
          new RemoteTransportException("primary's node",
            new ShardNotInPrimaryModeException(shardId, IndexShardState.STARTED)),
          new NodeDisconnectedException(null, "gone", "action", null))
        val search = p.replica.newSearchEngine(flushPrimary = _ =>
          refusals.nextOption() match
            case Some(e) => Future.failed(e)
            case None => Future.successful(flush(primary)))
        try
          docs(0, 5).foreach(id => p.primary.index(primary, id))
          Using.resource(search.acquireLastIndexCommit(true))(maxSeqNoOf(_) shouldBe 4)
          refusals.hasNext shouldBe false
        finally search.close()
      finally primary.close()

  atest("acquireLastIndexCommit(true) with no started primary fails at its time limit, and as its engine closes"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        val asked = new AtomicInteger()
        val search = p.replica.newSearchEngine(flushPrimary = id =>
          asked.incrementAndGet()
          Future.failed(new NoShardAvailableActionException(id, "no primary")))
        val engine = search.asInstanceOf[AspenSearchEngine]
        try
          engine.flushFirstTimeout = 1.second
          val e = intercept[EngineException](search.acquireLastIndexCommit(true))
          e.getCause.getMessage should include("no primary")
          asked.get should be > 1
          engine.flushFirstTimeout = 2.minutes
          val waiting = CompletableFuture.supplyAsync(() => Try(search.acquireLastIndexCommit(true)))
          val before = asked.get
          waitUntil(10.seconds)(asked.get > before + 1)
          search.close()
          waiting.get(10, TimeUnit.SECONDS).isFailure shouldBe true
        finally search.close()
      finally primary.close()

  atest("acquireLastIndexCommit(true) fails at its time limit rather than return an older commit"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        val next = flush(primary) + 1
        val search = p.replica.newSearchEngine(flushPrimary = _ => Future.successful(next))
        search.asInstanceOf[AspenSearchEngine].flushFirstTimeout = 1.second
        try
          val e = intercept[EngineException](search.acquireLastIndexCommit(true))
          e.getCause.getMessage should include(s"generation $next")
        finally search.close()
      finally primary.close()

  atest("an announcement of the shown point is already shown: the replica's version equals the primary's"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 5))
        val (term, version) = publishedPoint(p.index)
        val search = p.replica.newSearchEngine()
        val engine = search.asInstanceOf[AspenSearchEngine]
        try
          val begun = new AtomicInteger()
          engine.beforeAspenRefresh = () => begun.incrementAndGet(): Unit
          engine.announced(term, version) shouldBe false
          engine.refreshNeeded() shouldBe false
          // Given 300 ms to (wrongly) poll
          Thread.sleep(300)
          begun.get shouldBe 0
        finally search.close()
      finally primary.close()

  atest("an unshown announcement makes refreshNeeded true; refreshForAnnouncement shows it"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 5))
        val search = p.replica.newSearchEngine()
        val engine = search.asInstanceOf[AspenSearchEngine]
        try
          indexAndRefresh(p.primary, primary, docs(5, 10))
          val (term, version) = publishedPoint(p.index)
          engine.announced(term, version) shouldBe true
          engine.refreshNeeded() shouldBe true
          engine.refreshForAnnouncement()
          waitUntil(10.seconds)(count(search) == 10)
          // The engine records what it shows just after the new reader has become searchable
          waitUntil(10.seconds)(!engine.refreshNeeded())
          // An older announcement, arriving late, is already shown
          engine.announced(term, version - 1) shouldBe false
        finally search.close()
      finally primary.close()

  atest("refreshNeeded is false after a poll and turns true after the fallback interval"):
    onPairWith(Settings.builder().put(AspenStoreSettings.ReplicaFallbackPollInterval.getKey, "1s").build()): p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        try
          search.refreshNeeded() shouldBe false
          waitUntil(5.seconds)(search.refreshNeeded())
          maybeRefresh(search)
          search.refreshNeeded() shouldBe false
        finally search.close()
      finally primary.close()

  atest("an announcement during a poll in flight still leads to a poll that shows it"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 5))
        val search = p.replica.newSearchEngine()
        val engine = search.asInstanceOf[AspenSearchEngine]
        val entered = new CountDownLatch(1)
        val release = new CountDownLatch(1)
        try
          // Held after its Aspen read, before it shows anything: it has read the 5-document point
          engine.keptBehind = () =>
            entered.countDown()
            release.await()
            false
          val inFlight = Future(blocking(maybeRefresh(search)))(using ExecutionContext.global)
          entered.await(30, TimeUnit.SECONDS) shouldBe true
          indexAndRefresh(p.primary, primary, docs(5, 8))
          val (term, version) = publishedPoint(p.index)
          engine.announced(term, version) shouldBe true
          engine.refreshForAnnouncement()
          release.countDown()
          Await.result(inFlight, 30.seconds)
          waitUntil(10.seconds)(count(search) == 8)
          waitUntil(10.seconds)(!engine.refreshNeeded())
          count(search) shouldBe 8
        finally
          release.countDown()
          search.close()
      finally primary.close()

  atest("a refresh that keeps its reader behind leaves the announcement unshown"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        val engine = search.asInstanceOf[AspenSearchEngine]
        try
          val begun = new AtomicInteger()
          engine.beforeAspenRefresh = () => begun.incrementAndGet(): Unit
          engine.keptBehind = () => true
          indexAndRefresh(p.primary, primary, docs(1, 2))
          val (term, version) = publishedPoint(p.index)
          engine.announced(term, version) shouldBe true
          engine.refreshForAnnouncement()
          waitUntil(10.seconds)(begun.get >= 1)
          // The refresh ends under the refresh lock: a blocking refresh after it waits for it, and keeps behind too
          search.refresh("after")
          count(search) shouldBe 1
          engine.refreshNeeded() shouldBe true
        finally search.close()
      finally primary.close()

  atest("a failed poll leaves the announcement unshown"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        val engine = search.asInstanceOf[AspenSearchEngine]
        try
          val failed = new AtomicInteger()
          engine.beforeAspenRefresh = () =>
            if failed.getAndIncrement() == 0 then throw new IOException("Aspen unreachable")
          indexAndRefresh(p.primary, primary, docs(1, 2))
          val (term, version) = publishedPoint(p.index)
          engine.announced(term, version) shouldBe true
          maybeRefresh(search).refreshed shouldBe false
          failed.get shouldBe 1
          count(search) shouldBe 1
          engine.refreshNeeded() shouldBe true
        finally search.close()
      finally primary.close()

  atest("a handed-off primary's engine records no announcement"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        AspenHandoffs.mark(p.replica.shard.store)
        val search = p.replica.newSearchEngine()
        val engine = search.asInstanceOf[AspenSearchEngine]
        try
          indexAndRefresh(p.primary, primary, docs(1, 2))
          val (term, version) = publishedPoint(p.index)
          engine.announced(term, version) shouldBe false
          engine.refreshNeeded() shouldBe false
        finally
          search.close()
          AspenHandoffs.clear(p.replica.shard.store)
      finally primary.close()

  /** The wakes a held replica made of `primary`, in order: each answered at once with the primary engine's own wake,
    * until `answer` is replaced
    */
  private final class Wakes(primary: Engine):
    val made = new ConcurrentLinkedQueue[(ShardId, String)]()
    @volatile var answer: String => Future[PublishedPoint] = ofPrimary
    def ofPrimary(copy: String): Future[PublishedPoint] =
      Future.fromTry(Try(primary.asInstanceOf[AspenPrimaryEngine].wake(copy)))
    val wake: AspenEngineFactory.WakePrimary = (shardId, copy) =>
      made.add((shardId, copy))
      answer(copy)
    def count: Int = made.size

  /** Runs `body` with the pair, a primary engine that has published `doc-0`, the wakes made of it, and a replica's
    * engine showing it, its external refresh listeners `listeners`; then closes both engines
    */
  private def onHoldable[T](listeners: RefreshListeners*)
                           (body: (Pair, Engine, Wakes, AspenSearchEngine) => T): Future[T] =
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val wakes = Wakes(primary)
        val search = p.replica.newSearchEngine(refreshListeners = listeners, wakePrimary = wakes.wake)
          .asInstanceOf[AspenSearchEngine]
        try
          listeners.foreach(wire(_, search))
          body(p, primary, wakes, search)
        finally search.close()
      finally primary.close()

  /** Elasticsearch's own refresh listeners, to be wired to an engine by `wire` */
  private def refreshListeners(): RefreshListeners =
    new RefreshListeners(() => 1000, () => (), LogManager.getLogger(classOf[AspenSearchEngineSuite]),
      new ThreadContext(Settings.EMPTY), new MeanMetric())

  /** Wires `listeners` to `search`, as `IndexShard` wires them to its engine */
  private def wire(listeners: RefreshListeners, search: Engine): Unit =
    listeners.setCurrentRefreshLocationSupplier(() => search.getTranslogLastWriteLocation)
    listeners.setCurrentProcessedCheckpointSupplier(() => search.getProcessedLocalCheckpoint)
    listeners.setMaxIssuedSeqNoSupplier(() => search.getMaxSeqNo)

  /** Waits for a refresh covering a location taken now, as the next search of a search-idle replica does */
  private def awaitRefresh(listeners: RefreshListeners, search: Engine): CompletableFuture[java.lang.Boolean] =
    val fired = new CompletableFuture[java.lang.Boolean]()
    listeners.addOrNotify(search.getTranslogLastWriteLocation, b => fired.complete(b): Unit) shouldBe false
    fired

  /** Starts a `maybeRefresh`, its result as a future */
  private def startMaybeRefresh(engine: Engine): CompletableFuture[Engine.RefreshResult] =
    val f = new CompletableFuture[Engine.RefreshResult]()
    engine.maybeRefresh("test", ActionListener.wrap(r => f.complete(r): Unit, e => f.completeExceptionally(e): Unit))
    f

  atest("a held replica needs a refresh"):
    onHoldable(): (_, _, _, search) =>
      search.refreshNeeded() shouldBe false
      search.holdBack("copy") should not be empty
      search.held shouldBe true
      search.refreshNeeded() shouldBe true

  atest("a handed-off primary's engine is never held"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        AspenHandoffs.mark(p.replica.shard.store)
        val search = p.replica.newSearchEngine().asInstanceOf[AspenSearchEngine]
        try
          search.holdBack("copy") shouldBe None
          search.held shouldBe false
          search.refreshNeeded() shouldBe false
        finally
          search.close()
          AspenHandoffs.clear(p.replica.shard.store)
      finally primary.close()

  atest("maybeRefresh on a held replica wakes the primary, then shows its unrefreshed writes"):
    onHoldable(): (p, primary, wakes, search) =>
      search.holdBack("copy")
      p.primary.index(primary, "doc-1")
      maybeRefresh(search).refreshed shouldBe true
      count(search) shouldBe 2
      wakes.made.asScala.toSeq shouldBe Seq((p.replica.shard.shardId, "copy"))
      search.held shouldBe false
      search.announcementUnshown shouldBe false
      // No longer held, it polls without waking
      maybeRefresh(search).refreshed shouldBe false
      wakes.count shouldBe 1

  atest("maybeRefresh on a held replica does not block"):
    onHoldable(): (_, _, wakes, search) =>
      val woken = Promise[PublishedPoint]()
      wakes.answer = _ => woken.future
      search.holdBack("copy")
      val refreshed = startMaybeRefresh(search)
      wakes.count shouldBe 1
      refreshed.isDone shouldBe false
      woken.completeWith(wakes.ofPrimary("copy"))
      refreshed.get(30, TimeUnit.SECONDS)
      search.held shouldBe false

  atest("maybeRefresh calls during a wake share it"):
    onHoldable(): (p, primary, wakes, search) =>
      val woken = Promise[PublishedPoint]()
      wakes.answer = _ => woken.future
      search.holdBack("copy")
      p.primary.index(primary, "doc-1")
      val both = Seq.fill(2)(startMaybeRefresh(search))
      wakes.count shouldBe 1
      both.map(_.isDone) shouldBe Seq(false, false)
      woken.completeWith(wakes.ofPrimary("copy"))
      both.map(_.get(30, TimeUnit.SECONDS).refreshed) shouldBe Seq(true, true)
      count(search) shouldBe 2
      wakes.count shouldBe 1

  atest("refresh on a held replica polls without waking, and completes no waiting search"):
    val listeners = refreshListeners()
    onHoldable(listeners): (p, primary, wakes, search) =>
      // One that covers a location before it is held, so the one covered while held is not the first
      search.refresh("before")
      search.holdBack("copy")
      val fired = awaitRefresh(listeners, search)
      indexAndRefresh(p.primary, primary, docs(1, 2))
      search.refresh("test")
      count(search) shouldBe 2
      fired.isDone shouldBe false
      search.held shouldBe true
      wakes.count shouldBe 0
      maybeRefresh(search)
      fired.get(30, TimeUnit.SECONDS) shouldBe false
      wakes.count shouldBe 1

  atest("a poll in flight as the replica is held completes no search that waits since"):
    val listeners = refreshListeners()
    onHoldable(listeners): (p, primary, wakes, search) =>
      @volatile var fired = Option.empty[CompletableFuture[java.lang.Boolean]]
      search.beforeAspenRefresh = () =>
        search.beforeAspenRefresh = () => ()
        search.holdBack("copy")
        fired = Some(awaitRefresh(listeners, search))
      indexAndRefresh(p.primary, primary, docs(1, 2))
      search.refresh("test")
      count(search) shouldBe 2
      fired.get.isDone shouldBe false
      maybeRefresh(search)
      fired.get.get(30, TimeUnit.SECONDS) shouldBe false
      wakes.count shouldBe 1

  atest("a poll during a wake completes no waiting search"):
    val listeners = refreshListeners()
    onHoldable(listeners): (p, primary, wakes, search) =>
      val woken = Promise[PublishedPoint]()
      wakes.answer = _ => woken.future
      search.holdBack("copy")
      val fired = awaitRefresh(listeners, search)
      val refreshed = startMaybeRefresh(search)
      indexAndRefresh(p.primary, primary, docs(1, 2))
      search.refresh("test")
      count(search) shouldBe 2
      fired.isDone shouldBe false
      refreshed.isDone shouldBe false
      woken.completeWith(wakes.ofPrimary("copy"))
      refreshed.get(30, TimeUnit.SECONDS)
      fired.get(30, TimeUnit.SECONDS) shouldBe false

  atest("an ask during a wake is refused, and one overtaken by a wake is not confirmed"):
    onHoldable(): (_, _, wakes, search) =>
      val woken = Promise[PublishedPoint]()
      wakes.answer = _ => woken.future
      val ticket = search.holdBack("copy").get
      search.holdConfirmed(ticket) shouldBe true
      val refreshed = startMaybeRefresh(search)
      search.holdBack("copy") shouldBe None
      search.holdConfirmed(ticket) shouldBe false
      woken.completeWith(wakes.ofPrimary("copy"))
      refreshed.get(30, TimeUnit.SECONDS)
      search.holdConfirmed(ticket) shouldBe false
      val next = search.holdBack("copy").get
      search.holdConfirmed(ticket) shouldBe false
      search.holdConfirmed(next) shouldBe true

  atest("a failed wake keeps the replica held and is retried until it succeeds"):
    val listeners = refreshListeners()
    onHoldable(listeners): (p, primary, wakes, search) =>
      // The first fails its future, the second throws
      wakes.answer = copy => wakes.count match
        case 1 => Future.failed(new IOException("no primary"))
        case 2 => throw new IOException("no primary")
        case _ => wakes.ofPrimary(copy)
      search.holdBack("copy")
      p.primary.index(primary, "doc-1")
      val fired = awaitRefresh(listeners, search)
      // Completed by the failed attempt; the wake goes on
      maybeRefresh(search).refreshed shouldBe false
      fired.isDone shouldBe false
      search.held shouldBe true
      search.holdBack("copy") shouldBe None
      fired.get(30, TimeUnit.SECONDS) shouldBe false
      count(search) shouldBe 2
      search.held shouldBe false
      wakes.count shouldBe 3

  /** How the node of a primary on an older plugin, which does not know the wake, fails it */
  private def unknownWake: Exception =
    new RemoteTransportException("primary's node",
      new ActionNotFoundTransportException(TransportAspenWakeAction.NodeName))

  atest("a wake the primary's node does not know, its plugin being older, ends the hold and is not retried"):
    val listeners = refreshListeners()
    onHoldable(listeners): (p, primary, wakes, search) =>
      val woken = Promise[PublishedPoint]()
      wakes.answer = _ => woken.future
      val ticket = search.holdBack("copy").get
      // Published on schedule, as an older primary with search copies never idles
      indexAndRefresh(p.primary, primary, docs(1, 2))
      val fired = awaitRefresh(listeners, search)
      val refreshed = Seq.fill(2)(startMaybeRefresh(search))
      // As during any wake: the hold's end would end this one too
      search.holdBack("copy") shouldBe None
      woken.failure(unknownWake)
      fired.get(30, TimeUnit.SECONDS) shouldBe false
      refreshed.foreach(_.get(30, TimeUnit.SECONDS).refreshed shouldBe true)
      count(search) shouldBe 2
      search.held shouldBe false
      search.holdConfirmed(ticket) shouldBe false
      search.announcementUnshown shouldBe false
      search.refreshNeeded() shouldBe false
      Thread.sleep(AspenSearchEngine.RetryDelay.millis * 2)
      wakes.count shouldBe 1
      // It may be held again, by a newer primary
      search.holdBack("copy") should not be empty

  atest("a wake the primary's node refuses in any other way keeps the replica held, and is retried"):
    onHoldable(): (p, _, wakes, search) =>
      wakes.answer = _ => Future.failed(new RemoteTransportException("primary's node",
        new ShardNotInPrimaryModeException(p.replica.shard.shardId, IndexShardState.STARTED)))
      search.holdBack("copy")
      maybeRefresh(search).refreshed shouldBe false
      search.held shouldBe true
      Thread.sleep(AspenSearchEngine.RetryDelay.millis * 2)
      wakes.count should be > 1
      search.held shouldBe true

  atest("a poll that fails after a wake leaves the point unshown"):
    onHoldable(): (p, primary, wakes, search) =>
      val failed = new AtomicBoolean()
      search.beforeAspenRefresh = () =>
        if failed.compareAndSet(false, true) then throw new IOException("Aspen unreachable")
      search.holdBack("copy")
      p.primary.index(primary, "doc-1")
      maybeRefresh(search).refreshed shouldBe false
      failed.get shouldBe true
      count(search) shouldBe 1
      search.announcementUnshown shouldBe true
      search.held shouldBe false
      maybeRefresh(search).refreshed shouldBe true
      count(search) shouldBe 2
      wakes.count shouldBe 1

  atest("the poll after a wake waits for a poll in flight, then completes the waiting search"):
    val listeners = refreshListeners()
    onHoldable(listeners): (p, primary, wakes, search) =>
      val woken = Promise[PublishedPoint]()
      wakes.answer = _ => woken.future
      search.holdBack("copy")
      val fired = awaitRefresh(listeners, search)
      val refreshed = startMaybeRefresh(search)
      p.primary.index(primary, "doc-1")
      val parked = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      search.beforeAspenRefresh = () =>
        search.beforeAspenRefresh = () => ()
        parked.countDown()
        release.await()
      val inFlight = blockingly(search.refresh("in-flight"))
      try
        parked.await(30, TimeUnit.SECONDS) shouldBe true
        woken.completeWith(wakes.ofPrimary("copy"))
        // Skipped behind the poll in flight, it would have ended by now, completing `refreshed` and never `fired`
        Thread.sleep(500)
        search.held shouldBe false
        refreshed.isDone shouldBe false
        fired.isDone shouldBe false
      finally release.countDown()
      fired.get(30, TimeUnit.SECONDS) shouldBe false
      count(search) shouldBe 2
      refreshed.get(30, TimeUnit.SECONDS)
      Await.result(inFlight, 30.seconds)
      wakes.count shouldBe 1

  atest("a wake that succeeds after the engine closed refreshes nothing and fails nothing"):
    onHoldable(): (_, _, wakes, search) =>
      val woken = Promise[PublishedPoint]()
      wakes.answer = _ => woken.future
      search.holdBack("copy")
      val refreshed = startMaybeRefresh(search)
      val polls = new AtomicInteger()
      search.beforeAspenRefresh = () => polls.incrementAndGet(): Unit
      search.close()
      intercept[ExecutionException](refreshed.get(30, TimeUnit.SECONDS)).getCause shouldBe an[AlreadyClosedException]
      val escaped = new ConcurrentLinkedQueue[Throwable]()
      val before = Thread.getDefaultUncaughtExceptionHandler
      // Only this suite's pool: other suites run in the same JVM
      Thread.setDefaultUncaughtExceptionHandler: (t, e) =>
        if t.getName.contains("aspen-search-engine") then escaped.add(e): Unit
        else if before != null then before.uncaughtException(t, e)
      try
        // The engine applies the answer on this thread, and polls on the refresh pool
        woken.completeWith(wakes.ofPrimary("copy"))
        Thread.sleep(500)
      finally Thread.setDefaultUncaughtExceptionHandler(before)
      escaped.asScala.toSeq shouldBe empty
      polls.get shouldBe 0
      wakes.count shouldBe 1

  atest("closing during a wake ends its listeners and retries"):
    onHoldable(): (_, _, wakes, search) =>
      val woken = Promise[PublishedPoint]()
      wakes.answer = _ => woken.future
      search.holdBack("copy")
      val refreshed = startMaybeRefresh(search)
      search.close()
      intercept[ExecutionException](refreshed.get(30, TimeUnit.SECONDS)).getCause shouldBe an[AlreadyClosedException]
      woken.failure(new IOException("no primary"))
      Thread.sleep(3000)
      wakes.count shouldBe 1
      val late = intercept[ExecutionException](startMaybeRefresh(search).get(30, TimeUnit.SECONDS))
      late.getCause shouldBe an[AlreadyClosedException]
      wakes.count shouldBe 1

  atest("closing while a wake waits to be retried ends its listeners and retries"):
    onHoldable(): (_, _, wakes, search) =>
      wakes.answer = _ => Future.failed(new IOException("no primary"))
      search.holdBack("copy")
      maybeRefresh(search).refreshed shouldBe false
      // Joins the wake under way, whose next attempt never comes
      val refreshed = startMaybeRefresh(search)
      search.close()
      refreshed.isDone shouldBe true
      val made = wakes.count
      Thread.sleep(3000)
      wakes.count shouldBe made

  atest("a replica never looks inactive"):
    onHoldable(): (_, _, _, search) =>
      Thread.sleep(1100)
      System.nanoTime() - search.getLastWriteNanos should be < 1.second.toNanos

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

  atest("a get keeps a replica from idling for index.search.idle.after"):
    onPairWith(Settings.builder().put("index.search.idle.after", "1s").build()): p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        try
          search.allowSearchIdleOptimization() shouldBe true
          for (id, exists) <- Seq("doc-0" -> true, "none" -> false) do
            withClue(s"$id: "):
              p.replica.found(search, id, realtime = false) shouldBe exists
              search.allowSearchIdleOptimization() shouldBe false
              waitUntil(10.seconds)(search.allowSearchIdleOptimization())
          succeed
        finally search.close()
      finally primary.close()

  atest("a realtime get, or one on a handed-off primary's engine, does not keep the shard from idling"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine().asInstanceOf[AspenSearchEngine]
        try
          p.replica.found(search, "doc-0") shouldBe true
          search.timeSinceGet shouldBe None
          search.allowSearchIdleOptimization() shouldBe true
        finally search.close()
        AspenHandoffs.mark(p.replica.shard.store)
        val handedOff = p.replica.newSearchEngine().asInstanceOf[AspenSearchEngine]
        try
          p.replica.found(handedOff, "doc-0", realtime = false) shouldBe true
          handedOff.timeSinceGet shouldBe None
          handedOff.allowSearchIdleOptimization() shouldBe true
        finally
          handedOff.close()
          AspenHandoffs.clear(p.replica.shard.store)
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
          val begun = new AtomicInteger()
          search.asInstanceOf[AspenSearchEngine].beforeAspenRefresh = () => begun.incrementAndGet(): Unit
          val higher = listen(search, 2L)
          search.refresh("test")
          // Both refreshes, the listener's own and this one, have begun; a refresh after them waits for both to end
          waitUntil(30.seconds)(begun.get >= 2)
          search.refresh("after")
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
          // The listener's own refresh succeeds but shows term 1; its retry begins once it has ended
          waitUntil(30.seconds)(begun.get >= 2)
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
          // None completes while the refresh is held: given 200 ms to (wrongly) do so
          Thread.sleep(200)
          listeners.exists(_.isDone) shouldBe false
          gating = false
          gate.release()
          Await.result(held, 30.seconds)
          listeners.foreach(_.get(30, TimeUnit.SECONDS))
          // The held refresh, then the one listener-driven refresh that covers all n, and no retry after: the held
          // refresh left only listeners added after it began, which the listeners' own refresh covers. Waits out the
          // retry delay with a margin of 500 ms
          Thread.sleep(AspenSearchEngine.RetryDelay.millis + 500)
          begun.get shouldBe 2
        finally
          gating = false
          gate.release(100)
          search.close()
      finally primary.close()

  atest("a scheduled retry finds no listener waiting and refreshes nothing more"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        try
          val begun = new AtomicInteger()
          search.asInstanceOf[AspenSearchEngine].beforeAspenRefresh = () =>
            if begun.incrementAndGet() == 1 then throw new IOException("Aspen unreachable")
          val waiting = listen(search, 1L)
          // The listener's own refresh fails, which schedules a retry; an explicit refresh completes it first
          waitUntil(30.seconds)(begun.get >= 1)
          search.refresh("explicit")
          waiting.get(30, TimeUnit.SECONDS)
          val refreshes = begun.get
          // Waits out the retry delay with a margin of 500 ms
          Thread.sleep(AspenSearchEngine.RetryDelay.millis + 500)
          begun.get shouldBe refreshes
        finally search.close()
      finally primary.close()

  atest("a refresh that keeps its reader behind schedules no retry for listeners added while it ran"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        val engine = search.asInstanceOf[AspenSearchEngine]
        val gate = new Semaphore(0)
        @volatile var gating = true
        try
          val begun = new AtomicInteger()
          engine.beforeAspenRefresh = () =>
            begun.incrementAndGet()
            if gating then gate.acquire()
          engine.keptBehind = () => begun.get == 1
          val held = Future(blocking(search.refresh("held")))(using ExecutionContext.global)
          waitUntil(30.seconds)(gate.hasQueuedThreads)
          // Added while the first refresh runs, it queues its own refresh, which covers it
          val waiting = listen(search, 1L)
          gate.release()
          Await.result(held, 30.seconds)
          // The listener's refresh is held past the retry delay (with a margin of 500 ms): a retry scheduled by the
          // first refresh would queue a third
          waitUntil(30.seconds)(begun.get >= 2 && gate.hasQueuedThreads)
          Thread.sleep(AspenSearchEngine.RetryDelay.millis + 500)
          gating = false
          gate.release()
          waiting.get(30, TimeUnit.SECONDS)
          Thread.sleep(AspenSearchEngine.RetryDelay.millis + 500)
          begun.get shouldBe 2
        finally
          gating = false
          gate.release(100)
          search.close()
      finally primary.close()

  atest("a refresh that keeps its reader behind a newer point completes no term listener, and is retried"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val search = p.replica.newSearchEngine()
        val engine = search.asInstanceOf[AspenSearchEngine]
        try
          val begun = new AtomicInteger()
          engine.beforeAspenRefresh = () => begun.incrementAndGet(): Unit
          val real = engine.keptBehind
          // As a second gone file, or mirror mode's checkpoint not yet local, would: Aspen has a newer point, unshown
          engine.keptBehind = () => true
          indexAndRefresh(p.primary, primary, docs(1, 2))
          val waiting = listen(search, 1L)
          // The listener's own refresh, then a retry: nothing else refreshes the replica
          waitUntil(30.seconds)(begun.get >= 2)
          waiting.isDone shouldBe false
          count(search) shouldBe 1
          engine.keptBehind = real
          waiting.get(30, TimeUnit.SECONDS)
          count(search) shouldBe 2
        finally search.close()
      finally primary.close()

  atest("a refresh that fails or keeps its reader behind completes no wait_for location listener"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val listeners = refreshListeners()
        val search = p.replica.newSearchEngine(refreshListeners = Seq(listeners))
        val engine = search.asInstanceOf[AspenSearchEngine]
        try
          wire(listeners, search)
          indexAndRefresh(p.primary, primary, docs(1, 2))
          // A search-idle replica's next search waits so, for a refresh begun after it
          val fired = new CompletableFuture[java.lang.Boolean]()
          listeners.addOrNotify(search.getTranslogLastWriteLocation, b => fired.complete(b): Unit) shouldBe false
          engine.beforeAspenRefresh = () => throw new IOException("Aspen unreachable")
          maybeRefresh(search)
          fired.isDone shouldBe false
          engine.beforeAspenRefresh = () => ()
          val real = engine.keptBehind
          engine.keptBehind = () => true
          maybeRefresh(search)
          fired.isDone shouldBe false
          count(search) shouldBe 1
          engine.keptBehind = real
          maybeRefresh(search)
          fired.get(30, TimeUnit.SECONDS) shouldBe false
          count(search) shouldBe 2
        finally search.close()
      finally primary.close()

  atest("a refresh whose reader fails to be wrapped, after Aspen's poll succeeded, completes no wait_for location " +
      "listener"):
    onPair: p =>
      val primary = p.primary.openEngine()
      try
        indexAndRefresh(p.primary, primary, docs(0, 1))
        val listeners = refreshListeners()
        val search = p.replica.newSearchEngine(refreshListeners = Seq(listeners))
        val engine = search.asInstanceOf[AspenSearchEngine]
        try
          wire(listeners, search)
          indexAndRefresh(p.primary, primary, docs(1, 2))
          val fired = new CompletableFuture[java.lang.Boolean]()
          listeners.addOrNotify(search.getTranslogLastWriteLocation, b => fired.complete(b): Unit) shouldBe false
          // As reading the new point's soft deletes from Aspen would, once the poll found it
          engine.beforeWrap = () => throw new IOException("Aspen unreachable")
          maybeRefresh(search)
          fired.isDone shouldBe false
          count(search) shouldBe 1
          engine.beforeWrap = () => ()
          maybeRefresh(search)
          fired.get(30, TimeUnit.SECONDS) shouldBe false
          count(search) shouldBe 2
        finally search.close()
      finally primary.close()

  atest("a corruption failing a replica's engine is reported as itself, not as the refused corruption marker"):
    for
      index <- newIndex()
      res <- blockingly:
        val primaryDir = open(index)
        val replicaAspen = open(index)
        val pool = new TestThreadPool("aspen-search-engine")
        val primary = EngineFixture(primaryDir, pool, Translog.Durability.REQUEST)
        val replica = EngineFixture(new AspenShardDirectory(replicaAspen, replica = true), pool,
          Translog.Durability.REQUEST)
        try
          primary.bootstrap()
          val engine = primary.openEngine()
          try
            indexAndRefresh(primary, engine, docs(0, 1))
            val search = replica.newSearchEngine()
            try
              val corruption = new CorruptIndexException("checksum failed", "_0.cfs")
              LogCapture(classOf[Store]): messages =>
                search.failEngine("test", corruption)
                messages().filter(_.contains("corrupted")) shouldBe empty
              replica.failures.asScala.map(_._2).toSeq shouldBe Seq(corruption)
              replica.shard.store.isMarkedCorrupted shouldBe false
              replicaAspen.listAll().filter(_.startsWith(Store.CORRUPTED_MARKER_NAME_PREFIX)) shouldBe empty
            finally search.close()
          finally engine.close()
        finally
          primary.close()
          replica.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(replicaAspen.close())
          Try(primaryDir.close())
    yield res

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
