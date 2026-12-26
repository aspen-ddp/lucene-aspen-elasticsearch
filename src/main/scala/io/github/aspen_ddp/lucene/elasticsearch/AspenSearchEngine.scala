package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenNrtReaderManager
import io.github.aspen_ddp.lucene.elasticsearch.AspenPrimaryEngine.PublishedPoint
import org.apache.lucene.index.{DirectoryReader, FilterDirectoryReader, SegmentInfos, SoftDeletesDirectoryReaderWrapper}
import org.apache.lucene.search.ReferenceManager
import org.apache.lucene.store.AlreadyClosedException
import org.elasticsearch.ExceptionsHelper
import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.support.TransportActions
import org.elasticsearch.cluster.routing.SplitShardCountSummary
import org.elasticsearch.common.lucene.Lucene
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader
import org.elasticsearch.core.{IOUtils, TimeValue}
import org.elasticsearch.index.engine.{CompletionStatsCache, Engine, EngineConfig, EngineCreationFailureException,
  EngineException, SafeCommitInfo, Segment}
import org.elasticsearch.index.mapper.{DocumentParser, MappingLookup}
import org.elasticsearch.index.seqno.SeqNoStats
import org.elasticsearch.index.shard.ShardLongFieldRange
import org.elasticsearch.index.translog.{Translog, TranslogStats}
import org.elasticsearch.search.suggest.completion.CompletionStats
import org.elasticsearch.node.NodeClosedException
import org.elasticsearch.threadpool.ThreadPool
import org.elasticsearch.transport.ConnectTransportException

import java.io.{Closeable, IOException}
import java.util.concurrent.CountDownLatch
import java.util.concurrent.locks.ReentrantLock
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}
import java.util.function.{Consumer, Function}
import scala.annotation.tailrec
import scala.compiletime.uninitialized
import scala.concurrent.{Await, ExecutionContext, Future, Promise, TimeoutException}
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** The engine of a search replica of an Aspen index (a config not promotable to primary): it reads the primary's index
  * in place through an `AspenNrtReaderManager` on the shard's own `AspenDirectory`, showing the newer of the primary's
  * latest published NRT point and its newest commit. It never writes to the index, takes `write.lock` or sets a lock
  * token, and receives no operations: it has no translog. Ported from lucene-aspen-opensearch's `AspenReplicaEngine`
  * onto Elasticsearch's `Engine`, answering each operation it cannot perform as `ReadOnlyEngine` does, but for force
  * merges, which are no-ops: the primary merges, and the replica shows the merged segments at its next refresh.
  *
  * A primary handed off to a relocation target (its store marked in `AspenHandoffs`) gets this engine too, through
  * `IndexShard.resetEngine`, and keeps serving searches until it is removed. It runs on the primary's writer-mode
  * directory, which it only reads, as on a replica's. It refuses writes with `AlreadyClosedException`, so
  * Elasticsearch retries them on the new primary, where a replica refuses them with `UnsupportedOperationException`.
  *
  * Readers are wrapped as `ReadOnlyEngine` wraps them (soft deletes applied, then `ElasticsearchDirectoryReader`), by a
  * `ReferenceManager` over the Aspen manager that both searcher scopes use, warmed with the config's warmer before they
  * are shown, and on which the config's internal and external refresh listeners are wired. `refresh` refreshes it
  * blocking, `maybeRefresh` without blocking (it skips if a refresh is in flight); both always poll Aspen, but for
  * `maybeRefresh` on a held engine (below).
  *
  * The primary announces each point it publishes (its term and `SegmentInfos` version) to the nodes of its search
  * copies, which record it here (`announced`, keeping the newest). An announcement is shown once the shown point has a
  * higher term, or the same term and a version at least the announced one (a shown point with no term never shows
  * one). `refreshNeeded` is true while the newest announcement is not shown, or once the last poll (any refresh,
  * whatever started it, failed or kept behind included; the open counts as one) began at least
  * `index.aspen.replica_fallback_poll_interval` ago: otherwise the scheduled refresh skips the engine and nothing reads
  * Aspen. The fallback catches up a replica whose announcement was lost. `refreshForAnnouncement` queues a blocking
  * refresh for a searched replica, sharing the listeners' queue (at most one queued per shard). A refresh that fails or
  * keeps its reader behind leaves the announcement unshown, so the next scheduled refresh retries it. A handed-off
  * primary's engine records no announcement. Sequence-number state comes from the shown point's user data
  * (`CheckpointUserData`); the last synced global checkpoint is its local checkpoint, the data being durable in Aspen.
  * A failing refresh is logged at warn and keeps what was shown: Aspen being unreachable never fails the engine. A
  * refresh polls Aspen before it tells the reader manager's listeners anything, and tells them only if it reached the
  * newest point: one that fails, or keeps its reader behind a newer point it cannot show yet, completes no waiter
  * (Elasticsearch's location listeners included), and is retried while term-and-generation listeners wait.
  *
  * While nobody searches the shard, the primary may ask this copy to be held back (`holdBack`), and once every copy is
  * held it skips scheduled refreshes, so what is published may be old. A held engine therefore completes no waiting
  * search until it has woken its primary, whatever else it is told or shows: `refreshNeeded` is true, and
  * `maybeRefresh` (Elasticsearch's scheduled refresh, and the one a search of a search-idle shard starts) wakes the
  * primary, which refreshes and publishes, and polls after. Any other poll of a held engine (an explicit refresh's, an
  * announcement's) shows what it finds, but tells the refresh listeners only of the location covered before (see
  * `poll`). One wake is under way at a time, which later `maybeRefresh` calls join; a failed attempt is logged at debug
  * and repeated after `RetryDelay`, until one succeeds, which ends the hold, or the engine closes. A primary whose node
  * runs an older plugin, which does not know the wake, never idles while it has search copies: that answer ends the
  * hold as a success does. See `AspenHold`, and
  * docs/superpowers/specs/2026-12-25-group-wide-search-idling-design.md
  *
  * Elasticsearch neither counts a non-realtime get on a replica as a search nor makes it wait for a refresh, so the
  * engine records when it served the last one (`timeSinceGet`), and for `index.search.idle.after` from then allows no
  * search-idle skip (`allowSearchIdleOptimization`) and is not to be held back (`untilUnread`). The first such get
  * after a quiet spell may read an old point; the next scheduled refresh then catches the replica up.
  *
  * `addPrimaryTermAndGenerationListener` completes, with the shown point's commit generation, from the first refresh
  * that begins after the listener was added, reaches the newest point, and shows a point whose primary term is at least
  * the one asked
  * (a point with no term counts as `UNKNOWN_PRIMARY_TERM`). The generation asked is not compared: every request that
  * waits on a replica is sent after the primary's refresh or flush returned, which published first, so any refresh
  * begun afterwards shows that point or a newer one (see "Search engine" in
  * docs/superpowers/specs/2026-12-18-search-replicas-design.md). Adding a listener queues a blocking refresh on the
  * refresh pool unless one is queued and not yet begun, which covers it: at most one per shard waits there. While
  * listeners added before it wait, a refresh that failed, kept its reader behind, or does not show the term they wait
  * for, is retried after `RetryDelay` (unless every listener has completed by then), so a search-idle shard that is not
  * polled still completes them once Aspen answers and the term is published. Listeners still waiting when the engine
  * closes fail with `AlreadyClosedException`.
  *
  * A shown point whose state cannot be read (malformed user data) keeps the previous state, logged at warn; the
  * refresh's other listeners still run. An announcement of that point then stays unshown, so the replica polls at
  * each scheduled refresh, as before announcements.
  *
  * Closing closes the reader manager. Nothing depends on it: the readers' open files are registered under the
  * directory's lease, which expires on its own
  */
final class AspenSearchEngine(config: EngineConfig,
                              flushPrimary: AspenEngineFactory.FlushPrimary = AspenEngineFactory.NoFlushPrimary,
                              wakePrimary: AspenEngineFactory.WakePrimary = AspenEngineFactory.NoWakePrimary)
    extends Engine(config):
  import AspenSearchEngine.*

  /** Whether the engine is a handed-off primary's (its store marked in `AspenHandoffs` as it was opened) */
  private val handedOff = AspenHandoffs.isMarked(config.getStore)

  /** Tests: runs as each refresh begins to read Aspen; an exception fails that refresh */
  @volatile private[elasticsearch] var beforeAspenRefresh: () => Unit = () => ()

  /** Tests: runs as a refresh wraps the reader it found, before it shows it; an exception fails that refresh */
  @volatile private[elasticsearch] var beforeWrap: () => Unit = () => ()

  /** Tests: runs as the state of a newly shown point is read; an exception fails that read, as malformed user data
    * would
    */
  @volatile private[elasticsearch] var beforeShownRead: () => Unit = () => ()

  /** Tests: whether the last Aspen refresh kept its reader behind a newer point it could not show yet; tests replace
    * it to make a refresh do so
    */
  @volatile private[elasticsearch] var keptBehind: () => Boolean = () => aspenManager.lastRefreshKeptBehind

  /** The longest `acquireLastIndexCommit` waits for its primary's flush and then to see its commit; tests shorten it */
  @volatile private[elasticsearch] var flushFirstTimeout: FiniteDuration = FlushFirstTimeout

  /** What the shown point holds */
  @volatile private var shown: Shown = uninitialized

  /** The newest commit, read at open and whenever the shown point changes */
  @volatile private var lastCommitted: SegmentInfos = uninitialized

  /** How many times the shown point changed: a refresh reports whether it did */
  private val changes = new AtomicLong()

  /** The last location `getTranslogLastWriteLocation` handed out */
  private val lastWriteLocations = new AtomicLong()

  // Set once by the constructor; volatile so other threads see them, as final fields would be seen
  @volatile private var readerManager: SearchReaderManager = uninitialized
  @volatile private var completionStatsCache: CompletionStatsCache = uninitialized

  /** Guards `begun`, `waiting`, `wakeWaiters` and `listenersClosed` */
  private val listenersLock = new Object

  /** How many refreshes have begun */
  private var begun = 0L

  /** The term-and-generation listeners still waiting, newest first */
  private var waiting: List[Waiting] = Nil

  /** Set as the engine closes: listeners added later fail at once */
  private var listenersClosed = false

  /** Whether this copy is held, and its wake under way */
  private val hold = new AspenHold

  /** The allocation id last given to `holdBack`, which a wake is for. Set before the engine is held, so a wake sees
    * it
    */
  @volatile private var heldCopy: String = null

  /** The `maybeRefresh` calls waiting for the wake under way, newest first; empty while not held. One joins, and the
    * wake's success ends the hold and takes them all, in one step under `listenersLock`: none is left behind
    */
  private var wakeWaiters: List[WakeWaiter] = Nil

  /** Whether a retry of a failed refresh is scheduled for waiting listeners */
  private val retryScheduled = new AtomicBoolean()

  /** Whether a refresh for listeners or an announcement is queued on the refresh pool and has not yet begun (see
    * `queueRefresh`): set when one is submitted, cleared as any refresh begins (before it counts in `begun`), which
    * covers every listener added and every announcement recorded before
    */
  private val listenersRefreshQueued = new AtomicBoolean()

  /** The newest announcement recorded (`announced`), or null before the first */
  private val announcement = new AtomicReference[Announcement](null)

  /** When the last poll began, on the thread pool's relative clock: the engine's open, which reads the newest point,
    * counts as one. `refreshNeeded` turns true once it is the fallback interval old
    */
  @volatile private var lastPollNanos = config.getThreadPool.relativeTimeInNanos

  /** When the last non-realtime get began, on the thread pool's relative clock; `None` before the first */
  @volatile private var lastGetNanos: Option[Long] = None

  /** Runs refreshes one at a time: each polls Aspen, then shows what it found */
  private val refreshLock = new ReentrantLock()

  /** The thread showing a refresh's reader, while it does, and the location that refresh covers: the refresh
    * listeners, which take `getTranslogLastWriteLocation` as the refresh begins, are given that location
    */
  @volatile private var showingThread: Thread = null
  @volatile private var showingLocation = 0L

  /** The last location a refresh covered: one that began while not held, and reached the newest point. Guarded by
    * `refreshLock`
    */
  private var coveredLocation = 0L

  store.incRef()
  @volatile private var aspenManager: AspenNrtReaderManager = null
  try
    lastCommitted = store.readLastCommittedSegmentsInfo()
    aspenManager = new AspenNrtReaderManager(AspenTranslogProvider.aspenDirectoryOf(store))
    readerManager = new SearchReaderManager(aspenManager)
    shown = withReader(Shown.of)
    // First, so the listeners after it see the state of the point they are told of
    readerManager.addListener(new ReferenceManager.RefreshListener:
      override def beforeRefresh(): Unit = ()
      override def afterRefresh(didRefresh: Boolean): Unit = if didRefresh then shownChanged()
    )
    completionStatsCache = new CompletionStatsCache(() => acquireSearcher("completion_stats"))
    readerManager.addListener(completionStatsCache)
    config.getExternalRefreshListener.forEach(l => readerManager.addListener(l))
    config.getInternalRefreshListener.forEach(l => readerManager.addListener(l))
  catch
    case NonFatal(e) =>
      IOUtils.closeWhileHandlingException(Option(readerManager).getOrElse(aspenManager))
      store.decRef()
      throw new EngineCreationFailureException(shardId, "failed to open the search engine of an Aspen replica", e)

  /** Runs `body` on the shown reader */
  private def withReader[T](body: DirectoryReader => T): T =
    val reader = readerManager.acquire()
    try body(reader)
    finally readerManager.release(reader)

  /** Warms a new reader before it is shown; a failure is logged and the reader shown anyway */
  private def warm(reader: ElasticsearchDirectoryReader): Unit =
    try config.getWarmer.warm(reader)
    catch
      case NonFatal(e) =>
        if !isClosed.get then logger.warn(s"Warming a new reader of $shardId failed", e)

  /** The shown point changed: reads its state, and the newest commit again (each kept if its read fails, so the
    * refresh's later listeners still run)
    */
  private def shownChanged(): Unit =
    changes.incrementAndGet()
    try
      beforeShownRead()
      shown = withReader(Shown.of)
    catch
      case NonFatal(e) =>
        if !isClosed.get then
          logger.warn(s"Reading the state of the point $shardId shows failed; keeping the previous state", e)
    try lastCommitted = store.readLastCommittedSegmentsInfo()
    catch
      case NonFatal(e) =>
        if !isClosed.get then logger.warn(s"Reading the newest commit of $shardId failed; keeping the previous", e)

  /** Completes the listeners waiting since before refresh `ticket`, which reached the newest point, if the shown term
    * suffices. If listeners from before it still wait (for a term not yet shown), a retry is scheduled: nothing else
    * may refresh a search-idle shard. Those added since it began need none: each found a refresh queued after it began,
    * or queued one
    */
  private def completeListeners(ticket: Long): Unit =
    val s = shown
    val term = s.primaryTerm.getOrElse(Engine.UNKNOWN_PRIMARY_TERM)
    val (ready, more) = listenersLock.synchronized:
      val (done, rest) = waiting.partition(w => w.after < ticket && term >= w.minPrimaryTerm)
      waiting = rest
      (done, rest.exists(_.after < ticket))
    if more then retryLater()
    ready.reverse.foreach: w =>
      try w.listener.onResponse(java.lang.Long.valueOf(s.generation))
      catch case NonFatal(e) => logger.warn(s"A primary term and generation listener of $shardId failed", e)

  private def hasWaiting: Boolean = listenersLock.synchronized(waiting.nonEmpty)

  /** After refresh `ticket` showed nothing new: a retry if listeners added before it began wait. Those added since
    * need none: each found a refresh queued after it began, or queued one
    */
  private def retryForListenersBefore(ticket: Long): Unit =
    if listenersLock.synchronized(waiting.exists(_.after < ticket)) then retryLater()

  /** Runs a refresh while the engine is open (a close waits for it): blocking, or skipped if one is in flight. See
    * `poll`
    */
  private def refreshing(source: String, blocking: Boolean): Unit =
    val ref = acquireEnsureOpenRef()
    try
      if blocking then refreshLock.lock()
      if blocking || refreshLock.tryLock() then
        try poll(source)
        finally refreshLock.unlock()
    finally ref.close()

  /** One refresh, under `refreshLock`. It polls Aspen first, then shows what it found through the reader manager, whose
    * listeners (Elasticsearch's refresh listeners among them) are told only of a refresh that reached the newest point:
    * one that fails, or keeps its reader behind a newer point it cannot show yet (a second gone file; later, mirror
    * mode's point not yet local), tells them nothing, so it completes no waiter, and while listeners wait a retry is
    * scheduled. A refresh that reached the newest point covers every location handed out before it polled
    * (`getTranslogLastWriteLocation`), unless the engine was held as it began: it then covers no more than the refresh
    * before did, as the primary may have writes it has not published, so it completes no waiting search and leaves
    * Elasticsearch's pending refresh pending. Held or not, it completes the term-and-generation listeners added before
    * it began: each follows a refresh of the primary. A failure is logged and keeps the shown reader, unless the engine
    * is closed
    */
  private def poll(source: String): Unit =
    // Every location handed out before is below it, every later one above
    val location = lastWriteLocations.incrementAndGet()
    // Read after `location` is taken and before Aspen is polled: a search made to wait by a later hold waits for a
    // later location, and a wake that ended earlier has published what this poll reads
    val held = hold.held
    val ticket = listenersLock.synchronized:
      listenersRefreshQueued.set(false)
      begun += 1
      begun
    // Whatever started it, and whether or not it shows anything
    lastPollNanos = config.getThreadPool.relativeTimeInNanos
    try
      beforeAspenRefresh()
      aspenManager.maybeRefreshBlocking()
      if keptBehind() then
        logger.debug(s"Refreshing $shardId ($source) kept the shown reader behind a newer point; retrying")
        retryForListenersBefore(ticket)
      else
        readerManager.prepare()
        showingLocation = if held then coveredLocation else location
        showingThread = Thread.currentThread()
        try readerManager.maybeRefreshBlocking()
        finally
          showingThread = null
          readerManager.discardPrepared()
        coveredLocation = showingLocation
        completeListeners(ticket)
    catch
      case e: AlreadyClosedException if isClosed.get => throw e
      case NonFatal(e) =>
        logger.warn(s"Refreshing $shardId ($source) failed; the shown reader stays", e)
        retryForListenersBefore(ticket)

  /** A blocking refresh for waiting listeners, on the refresh pool, unless one is queued and has not yet begun, which
    * covers them (see `queueRefresh`); if it cannot be queued, it is retried after `RetryDelay`
    */
  private def refreshForListeners(): Unit =
    queueRefresh("primary_term_and_generation", () => retryLater())

  /** Queues a blocking refresh (`source`) on the refresh pool, unless one is queued and has not yet begun: that one
    * begins after every listener added and every announcement recorded so far, so it covers them. At most one is
    * queued per shard, whatever queued it, so listeners (one per realtime get on the replica) and announcements (one
    * per primary publish) cannot fill the node's refresh pool with refreshes of one shard. Runs `notQueued` if the pool
    * refuses it
    */
  private def queueRefresh(source: String, notQueued: () => Unit): Unit =
    if listenersRefreshQueued.compareAndSet(false, true) then
      try
        config.getThreadPool.executor(ThreadPool.Names.REFRESH).execute(() =>
          try refreshing(source, blocking = true)
          catch
            case e: AlreadyClosedException => logger.debug(s"$shardId closed before its refresh ($source)", e)
            case NonFatal(e) => logger.warn(s"The refresh of $shardId ($source) failed", e))
      catch
        case NonFatal(e) =>
          listenersRefreshQueued.set(false)
          logger.warn(s"Queueing a refresh of $shardId ($source) failed", e)
          notQueued()

  /** Schedules a listeners' refresh after `RetryDelay`, if listeners wait and none is scheduled */
  private def retryLater(): Unit =
    if hasWaiting && !isClosed.get && retryScheduled.compareAndSet(false, true) then
      try
        config.getThreadPool.schedule(() =>
          retryScheduled.set(false)
          // Listeners may all have completed since, from another refresh
          if hasWaiting then refreshForListeners(), RetryDelay, config.getThreadPool.generic())
        : Unit
      catch
        case NonFatal(e) =>
          retryScheduled.set(false)
          logger.warn(s"Scheduling a refresh of $shardId for its listeners failed", e)

  private def refreshResult(before: Long): Engine.RefreshResult =
    val s = shown
    new Engine.RefreshResult(changes.get != before, s.primaryTerm.getOrElse(Engine.UNKNOWN_PRIMARY_TERM), s.generation)

  override def refresh(source: String): Engine.RefreshResult =
    val before = changes.get
    refreshing(source, blocking = true)
    refreshResult(before)

  /** Polls Aspen, unless a refresh is in flight. While held, wakes the primary first, joining the wake under way if
    * there is one, and polls after; it returns at once, and `listener` completes once that poll is done, or, with an
    * unchanged result, once the attempt to wake fails (the wake goes on)
    */
  override def maybeRefresh(source: String, listener: ActionListener[Engine.RefreshResult]): Unit =
    val before = changes.get
    val (joined, begins) = listenersLock.synchronized:
      if hold.held && !listenersClosed then
        wakeWaiters = WakeWaiter(before, listener) :: wakeWaiters
        (true, hold.beginWake())
      else
        (false, false)
    if begins then wake()
    if !joined then
      ActionListener.completeWith(listener, () =>
        refreshing(source, blocking = false)
        refreshResult(before))

  /** One attempt of the wake under way, unless the engine is closed. Never waits: the primary's answer is applied on
    * whichever thread brings it (`woken`, `wakeFailed`)
    */
  private def wake(): Unit =
    if !isClosed.get then
      val answer =
        try wakePrimary(shardId, heldCopy)
        catch case NonFatal(e) => Future.failed(e)
      answer.onComplete {
        case Success(point) => woken(Some(point))
        case Failure(e) if TransportAspenWakeAction.isUnknown(e) =>
          logger.debug(s"The node of the primary of $shardId runs an older plugin, whose primaries never idle", e)
          woken(None)
        case Failure(e) => wakeFailed(e)
      }(using ExecutionContext.parasitic)

  /** The primary was woken and has published `point`, or (`None`) its node runs an older plugin, which does not know
    * the wake: its primary holds nothing back while it has search copies, so there is nothing to wake, and no point to
    * record. Either way ends the hold, records the point, if any, as announced, then polls on the refresh pool,
    * blocking (a poll in flight may have read Aspen before the primary published), and completes the `maybeRefresh`
    * calls that waited. Not through `queueRefresh`: a refresh queued already would cover the point, but they would have
    * none of their own to complete after. If the poll fails or cannot be queued, the point stays an unshown
    * announcement, which the next scheduled refresh polls for; without a point, that refresh polls for the searches
    * still waiting, as Elasticsearch's scheduled refresh does whatever the engine needs
    */
  private def woken(point: Option[PublishedPoint]): Unit =
    val waiters = listenersLock.synchronized:
      hold.endWake()
      takeWakeWaiters()
    point.foreach(p => announced(p.primaryTerm, p.version))
    def complete(polled: Try[Unit]): Unit = completeWakeWaiters(waiters): w =>
      polled.get
      refreshResult(w.before)
    try
      config.getThreadPool.executor(ThreadPool.Names.REFRESH).execute(() =>
        complete(Try(refreshing("wake", blocking = true))))
    catch
      case NonFatal(e) =>
        logger.debug(s"Queueing the refresh of $shardId after its primary was woken failed", e)
        complete(Failure(e))

  /** An attempt to wake a primary that may be holding writes back failed: completes the `maybeRefresh` calls waiting so
    * far, nothing having changed, and schedules the next attempt after `RetryDelay`, unless the engine is closed. The
    * wake stays under way
    */
  private def wakeFailed(cause: Throwable): Unit =
    logger.debug(s"Waking the primary of $shardId failed", cause)
    completeWakeWaiters(listenersLock.synchronized(takeWakeWaiters()))(_ => refreshResult(changes.get))
    if !isClosed.get then
      try config.getThreadPool.schedule(() => wake(), RetryDelay, config.getThreadPool.generic()): Unit
      catch
        // Only as the node stops
        case NonFatal(e) => logger.debug(s"Scheduling another wake of the primary of $shardId failed", e)

  /** Takes the calls waiting for the wake under way; with `listenersLock` held */
  private def takeWakeWaiters(): List[WakeWaiter] =
    val w = wakeWaiters
    wakeWaiters = Nil
    w

  /** Completes each of `waiters`, oldest first, with its `result`, or fails it if that throws */
  private def completeWakeWaiters(waiters: List[WakeWaiter])(result: WakeWaiter => Engine.RefreshResult): Unit =
    waiters.reverse.foreach: w =>
      try ActionListener.completeWith(w.listener, () => result(w))
      catch case NonFatal(e) => logger.warn(s"A refresh listener of $shardId failed", e)

  /** Marks the engine held, for its primary's ask to the copy `allocationId` (this shard's own), or as it opens when
    * its recovery could not wake the primary (`TransportAspenReplicaRecoveryAction`, which needs no ticket): from now
    * on it completes no waiting search before it has woken the primary. Answers a ticket: the ask consents only if
    * `holdConfirmed` accepts it, once a refresh is recorded pending, and otherwise refuses, though the engine stays
    * held. `None`, a refusal, while a wake is under way, or on a handed-off primary's engine, whose point is frozen
    */
  def holdBack(allocationId: String): Option[Long] =
    if handedOff then
      None
    else
      heldCopy = allocationId
      hold.mark()

  /** Whether the engine is still held by the `holdBack` that answered `ticket`: no wake has begun since */
  def holdConfirmed(ticket: Long): Boolean = hold.confirms(ticket)

  /** Whether the engine is held: marked by `holdBack`, and its primary not woken since */
  def held: Boolean = hold.held

  /** Now: a replica never looks inactive. `IndexShard.flushOnIdle`, its only reader, would otherwise mark it so minutes
    * after the engine opened, as it sees no writes, and Elasticsearch skips no refresh of an inactive shard: it would
    * poll at each announcement, or wake its primary, with nobody searching. There is nothing here to flush
    */
  override def getLastWriteNanos: Long = System.nanoTime()

  /** Whether the scheduled refresh should poll Aspen: the engine is held (so its primary is to be woken first), a
    * recorded announcement is not shown yet, or the last poll began at least
    * `index.aspen.replica_fallback_poll_interval` ago (read at each call: the setting is dynamic). Otherwise
    * `IndexShard.scheduledRefresh` skips the engine, and nothing reads Aspen
    */
  override def refreshNeeded(): Boolean =
    hold.held || announcementUnshown || fallbackDue

  /** How long since the last non-realtime get served from the shown point, on the thread pool's relative clock (cached,
    * so up to its update interval, 200 ms by default, off); `None` before the first. Realtime gets do not count: each
    * follows a refresh of the primary where it needs one, so it is current however idle the shard is. Nor does any get
    * on a handed-off primary's engine, where Elasticsearch counts a non-realtime one as a search
    */
  def timeSinceGet: Option[FiniteDuration] =
    lastGetNanos.map(last => (config.getThreadPool.relativeTimeInNanos - last).nanos)

  /** In how long the last get will be `index.search.idle.after` old (read at each call: the setting is dynamic), so
    * that the replica no longer counts as read by gets; `None` if it does not now
    */
  def untilUnread: Option[FiniteDuration] =
    timeSinceGet.map(config.getIndexSettings.getSearchIdleAfter.nanos.nanos - _).filter(_ > Duration.Zero)

  /** Whether `IndexShard.scheduledRefresh` may skip a refresh while the shard is search-idle: not while a get came
    * within `index.search.idle.after`. Elasticsearch does not count such a get as a search, and no get waits for the
    * refresh a skip records pending, so a replica only read by gets would stay old without bound
    */
  override def allowSearchIdleOptimization(): Boolean = untilUnread.isEmpty

  /** Whether the last poll began at least the fallback interval ago */
  private def fallbackDue: Boolean =
    val interval = AspenStoreSettings.ReplicaFallbackPollInterval.get(config.getIndexSettings.getSettings)
    config.getThreadPool.relativeTimeInNanos - lastPollNanos >= interval.nanos

  /** Records that the primary published the point of `primaryTerm` and `SegmentInfos` version `version`, keeping the
    * newest announcement (by term, then version), and answers whether the newest recorded is not shown yet: if so,
    * `refreshNeeded` is true until a poll shows it. A handed-off primary's engine records nothing and answers false:
    * its point is frozen until it is removed
    */
  def announced(primaryTerm: Long, version: Long): Boolean =
    if handedOff then
      false
    else
      val a = announcement.updateAndGet(prev => Announcement.newest(prev, Announcement(primaryTerm, version)))
      !isShown(a)

  /** Whether an announcement is recorded and not shown yet: a poll has yet to show the newest point announced */
  def announcementUnshown: Boolean =
    val a = announcement.get
    a != null && !isShown(a)

  /** Whether the shown point is `a`'s or newer: a higher term, or the same term and a version at least `a`'s. A shown
    * point with no term counts as not shown
    */
  private def isShown(a: Announcement): Boolean =
    val s = shown
    s.primaryTerm match
      case Some(term) => term > a.primaryTerm || (term == a.primaryTerm && s.version >= a.version)
      case None => false

  /** A blocking refresh for an unshown announcement, on the refresh pool, unless one is queued and has not yet begun,
    * which covers it (see `queueRefresh`). Blocking, not skipped behind a poll in flight: that poll may have read Aspen
    * before the primary published. If it fails, keeps its reader behind or cannot be queued, the announcement stays
    * unshown, so `refreshNeeded` stays true and the next scheduled refresh retries
    */
  def refreshForAnnouncement(): Unit =
    queueRefresh("announcement", () => ())

  override def addPrimaryTermAndGenerationListener(minPrimaryTerm: Long, minGeneration: Long,
                                                   listener: ActionListener[java.lang.Long]): Unit =
    val added = listenersLock.synchronized:
      if listenersClosed then
        false
      else
        waiting = Waiting(minPrimaryTerm, begun, listener) :: waiting
        true
    if added then
      refreshForListeners()
    else
      listener.onFailure(new AlreadyClosedException(s"$shardId engine is closed", failedEngine.get))

  /** Completes `listener` at once with the last commit's generation, as `AspenPrimaryEngine` does. Never called on a
    * search replica: only on a separated index's old primary, when a hand-off has swapped this engine in just after a
    * `refresh=wait_for` write was refreshed, and so published, and before `PostWriteRefresh` asks. `Engine`'s own would
    * report that write failed, though it is durable
    */
  override def addFlushListener(location: Translog.Location, listener: ActionListener[java.lang.Long]): Unit =
    ActionListener.completeWith(listener, () =>
      ensureOpen()
      java.lang.Long.valueOf(getLastCommittedSegmentInfos.getGeneration))

  override protected def getReferenceManager(scope: Engine.SearcherScope)
    : ReferenceManager[ElasticsearchDirectoryReader] = readerManager

  /** From the shown point, as `ReadOnlyEngine` answers: a get that follows the primary's refresh finds what it shows.
    * A handed-off primary refuses a realtime get with `AlreadyClosedException`, so Elasticsearch retries it on another
    * copy or at the next cluster state: its frozen point misses what the target has acknowledged since. A replica
    * records a non-realtime get, whatever it finds, before reading. A get that the last check of an ask to be held back
    * missed is served from what the replica shows before the hold is lifted, so it may be old; the next scheduled
    * refresh, no longer skipped, then wakes the primary
    */
  override def get(get: Engine.Get, mappingLookup: MappingLookup, documentParser: DocumentParser,
                   splitShardCountSummary: SplitShardCountSummary,
                   searcherWrapper: Function[Engine.Searcher, Engine.Searcher]): Engine.GetResult =
    if handedOff && get.realtime then
      throw handedOffException("realtime gets")
    if !handedOff && !get.realtime then
      lastGetNanos = Some(config.getThreadPool.relativeTimeInNanos)
    getFromSearcher(get, acquireSearcher("get", Engine.SearcherScope.EXTERNAL, splitShardCountSummary,
      searcherWrapper), false)

  /** `_update` reads here without a permit: a handed-off primary refuses it as it refuses writes */
  override def getForUpdate(get: Engine.Get, mappingLookup: MappingLookup, documentParser: DocumentParser,
                            searcherWrapper: Function[Engine.Searcher, Engine.Searcher]): Engine.GetResult =
    throw noOperations()

  /** A search replica's realtime get (and multi-get) asks the primary's node: a handed-off primary refuses it with
    * `AlreadyClosedException`, which the replica retries at the next cluster state; a replica is never asked
    */
  override def getFromTranslog(get: Engine.Get, mappingLookup: MappingLookup, documentParser: DocumentParser,
                               searcherWrapper: Function[Engine.Searcher, Engine.Searcher]): Engine.GetResult =
    if handedOff then throw handedOffException("gets from the translog")
    else throw new UnsupportedOperationException(NoOperations)

  override def getLastCommittedSegmentInfos: SegmentInfos = lastCommitted

  override def getHistoryUUID: String = lastCommitted.getUserData.get(Engine.HISTORY_UUID_KEY)

  override def getWritingBytes: Long = 0

  override def getIndexThrottleTimeInMillis: Long = 0

  override def isThrottled: Boolean = false

  override def trimOperationsFromTranslog(belowTerm: Long, aboveSeqNo: Long): Unit = ()

  override def index(index: Engine.Index): Engine.IndexResult = throw noOperations()

  override def delete(delete: Engine.Delete): Engine.DeleteResult = throw noOperations()

  override def noOp(noOp: Engine.NoOp): Engine.NoOpResult = throw noOperations()

  /** What a write is refused with: on a handed-off primary, `AlreadyClosedException`, which Elasticsearch takes as the
    * shard not being available and retries on the primary its cluster state then names; on a search replica, which
    * never receives operations, `UnsupportedOperationException`
    */
  private def noOperations(): RuntimeException =
    if handedOff then handedOffException("writes")
    else new UnsupportedOperationException(NoOperations)

  private def handedOffException(what: String): AlreadyClosedException =
    new AlreadyClosedException(s"$shardId was handed off to a relocation target: it takes no $what")

  override def isTranslogSyncNeeded: Boolean = false

  override def asyncEnsureTranslogSynced(location: Translog.Location, listener: Consumer[Exception]): Unit =
    listener.accept(null)

  override def asyncEnsureGlobalCheckpointSynced(globalCheckpoint: Long, listener: Consumer[Exception]): Unit =
    listener.accept(null)

  override def syncTranslog(): Unit = ()

  override def acquireHistoryRetentionLock(): Closeable = () => ()

  override def countChanges(source: String, fromSeqNo: Long, toSeqNo: Long): Int = 0

  override def newChangesSnapshot(source: String, fromSeqNo: Long, toSeqNo: Long, requiredFullRange: Boolean,
                                  singleConsumer: Boolean, accessStats: Boolean, maxChunkSize: Long)
    : Translog.Snapshot = Translog.Snapshot.EMPTY

  /** As `ReadOnlyEngine`: only when nothing would need replaying */
  override def hasCompleteOperationHistory(reason: String, startingSeqNo: Long): Boolean =
    startingSeqNo > shown.maxSeqNo

  /** Nothing is retained here: the history is the primary's */
  override def getMinRetainedSeqNo: Long = shown.localCheckpoint + 1

  override def getTranslogStats: TranslogStats = new TranslogStats()

  /** Hands out a new location, above every one before, at each call: a replica learns of no writes, so "the last write"
    * is whatever was written before now. A refresh's listeners (Elasticsearch's `RefreshListeners`, and the shard's
    * pending-refresh tracking) take it as the reader manager's refresh begins, on the refreshing thread, which is given
    * the location taken as that refresh polled Aspen instead (see `poll`): a location is covered only by a refresh that
    * polled after it was handed out, and reached the newest point. That is what a search-idle shard waits for on its
    * next search: with one fixed location, the last refresh before the shard went idle would already cover it, and the
    * search would run before the replica polled
    */
  override def getTranslogLastWriteLocation: Translog.Location =
    if Thread.currentThread() eq showingThread then
      new Translog.Location(0, showingLocation, 0)
    else
      new Translog.Location(0, lastWriteLocations.incrementAndGet(), 0)

  override def getMaxSeqNo: Long = shown.maxSeqNo

  override def getProcessedLocalCheckpoint: Long = shown.localCheckpoint

  override def getPersistedLocalCheckpoint: Long = shown.localCheckpoint

  override def getSeqNoStats(globalCheckpoint: Long): SeqNoStats =
    val s = shown
    new SeqNoStats(s.maxSeqNo, s.localCheckpoint, globalCheckpoint)

  /** The shown point's local checkpoint: what it holds is durable in Aspen */
  override def getLastSyncedGlobalCheckpoint: Long = shown.localCheckpoint

  override def getIndexBufferRAMBytesUsed: Long = 0

  override def segments(): java.util.List[Segment] = java.util.Arrays.asList(getSegmentInfo(lastCommitted)*)

  override def segments(includeVectorFormatsInfo: Boolean, includeAutoCalibration: Boolean)
    : java.util.List[Segment] =
    java.util.Arrays.asList(getSegmentInfo(lastCommitted, includeVectorFormatsInfo, includeAutoCalibration)*)

  override def writeIndexingBuffer(): Unit = ()

  override def shouldPeriodicallyFlush(): Boolean = false

  /** As `ReadOnlyEngine`: nothing to flush, answered with the newest commit's generation */
  override protected def flushHoldingLock(force: Boolean, waitIfOngoing: Boolean,
                                          listener: Engine.FlushResultListener): Unit =
    listener.onResponse(new Engine.FlushResult(false, lastCommitted.getGeneration))

  override def trimUnreferencedTranslogFiles(): Unit = ()

  override def shouldRollTranslogGeneration(): Boolean = false

  override def rollTranslogGeneration(): Unit = ()

  /** A no-op: the primary merges the index this replica reads in place, which shows the merged segments at its next
    * refresh. A force merge runs on every copy of a shard (`TransportForceMergeAction`), so refusing it here would fail
    * every force merge of an index with replicas
    */
  override def forceMerge(flush: Boolean, maxNumSegments: Int, onlyExpungeDeletes: Boolean,
                          forceMergeUUID: String): Unit = ()

  /** The newest commit, read now; nothing keeps its files but the primary's deletion policy. With `flushFirst`, the
    * primary flushes first and the commit is that flush's or a newer one (`flushedCommit`): a shrink copies the commit
    * from whichever copy is on its node, and must not miss operations only the primary's translog holds. It fails with
    * `EngineException` rather than return an older commit
    */
  override def acquireLastIndexCommit(flushFirst: Boolean): Engine.IndexCommitRef =
    store.incRef()
    var acquired = false
    try
      val infos = if flushFirst then flushedCommit() else store.readLastCommittedSegmentsInfo()
      val ref = new Engine.IndexCommitRef(Lucene.getIndexCommit(infos, store.directory()), () => store.decRef())
      acquired = true
      ref
    catch
      case e: InterruptedException =>
        Thread.currentThread.interrupt()
        throw new EngineException(shardId, "Interrupted while the primary flushed", e)
      case NonFatal(e) => throw new EngineException(shardId, "Unable to read the newest commit", e)
    finally
      if !acquired then store.decRef()

  /** Has the primary flush, then waits, `flushFirstTimeout` in all, until this copy sees that commit or a newer one (a
    * hot copy's mirror may show an older one for a while) and its shown point covers it: Elasticsearch takes the
    * maximum sequence number that goes with the commit from the shown point (`getMaxSeqNo`). While the shard has no
    * started primary (it is lost, or moving) it asks again: failing at once would have Elasticsearch retry a shrink's
    * recovery with no pause, spending `index.allocation.max_retries` within the seconds a failover takes
    */
  private def flushedCommit(): SegmentInfos =
    val deadline = flushFirstTimeout.fromNow
    def await[T](f: Future[T], what: String): T =
      try Await.result(f, deadline.timeLeft.max(Duration.Zero))
      catch case _: TimeoutException => throw new IOException(s"$what took over $flushFirstTimeout")
    /** Waits before looking again; closing the engine ends the wait, as its store is held meanwhile */
    def pause(): Unit =
      Thread.sleep(FlushedCommitPoll.toMillis)
      if isClosed.get then
        throw new AlreadyClosedException(s"$shardId closed while its primary flushed")
    @tailrec def flushed(): Long =
      Try(await(flushPrimary(shardId), "flushing the primary")) match
        case Success(generation) => generation
        case Failure(e) if AspenSearchEngine.isPrimaryUnavailable(e) && deadline.hasTimeLeft() =>
          pause()
          flushed()
        case Failure(e) => throw e
    val generation = flushed()
    def awaitRefresh(): Unit =
      val refreshed = Promise[Unit]()
      addPrimaryTermAndGenerationListener(Engine.UNKNOWN_PRIMARY_TERM, generation,
        ActionListener.wrap(_ => refreshed.trySuccess(()): Unit, e => refreshed.tryFailure(e): Unit))
      await(refreshed.future, s"showing the primary's commit of generation $generation")
    awaitRefresh()
    var infos = store.readLastCommittedSegmentsInfo()
    def covered: Boolean = shown.maxSeqNo >= CheckpointUserData.decode(infos.getUserData).maxSeqNo
    while infos.getGeneration < generation || !covered do
      if deadline.isOverdue() then
        throw new IOException(AspenSearchEngine.notShown(generation, infos.getGeneration,
          CheckpointUserData.decode(infos.getUserData).maxSeqNo, shown.maxSeqNo, flushFirstTimeout))
      pause()
      if !covered then awaitRefresh()
      infos = store.readLastCommittedSegmentsInfo()
    // Elasticsearch reads more of the commit from its stats, which must be this commit's: they are read at a refresh,
    // which keeps the previous ones if that fails
    if infos.getGeneration > lastCommitted.getGeneration then lastCommitted = infos
    infos

  override def acquireSafeIndexCommit(): Engine.IndexCommitRef = acquireLastIndexCommit(false)

  override def getSafeCommitInfo: SafeCommitInfo =
    val committed = lastCommitted
    new SafeCommitInfo(CheckpointUserData.decode(committed.getUserData).localCheckpoint, committed.totalMaxDoc)

  override protected def closeNoLock(reason: String, closedLatch: CountDownLatch): Unit =
    if isClosed.compareAndSet(false, true) then
      try
        failWaiting()
        IOUtils.close(readerManager)
      catch case NonFatal(e) => logger.warn(s"Closing the reader manager of $shardId failed", e)
      finally
        try store.decRef()
        finally closedLatch.countDown()

  /** Fails every waiting listener, and every `maybeRefresh` call waiting for a wake; later ones fail at once */
  private def failWaiting(): Unit =
    val (failed, unwoken) = listenersLock.synchronized:
      listenersClosed = true
      val w = waiting
      waiting = Nil
      (w, takeWakeWaiters())
    completeWakeWaiters(unwoken)(_ => throw new AlreadyClosedException(s"$shardId engine is closed", failedEngine.get))
    failed.reverse.foreach: w =>
      try w.listener.onFailure(new AlreadyClosedException(s"$shardId engine is closed", failedEngine.get))
      catch case NonFatal(e) => logger.warn(s"A primary term and generation listener of $shardId failed", e)

  override def activateThrottling(): Unit = ()

  override def deactivateThrottling(): Unit = ()

  override def suspendThrottling(): Unit = ()

  override def resumeThrottling(): Unit = ()

  override def restoreLocalHistoryFromTranslog(runner: Engine.TranslogRecoveryRunner): Int = 0

  override def fillSeqNoGaps(primaryTerm: Long): Int = 0

  /** As `ReadOnlyEngine`: runs `runner` over an empty snapshot */
  override def recoverFromTranslog(runner: Engine.TranslogRecoveryRunner, recoverUpToSeqNo: Long,
                                   listener: ActionListener[Void]): Unit =
    ActionListener.completeWith(listener, () =>
      val ref = acquireEnsureOpenRef()
      try
        try runner.run(this, Translog.Snapshot.EMPTY)
        catch
          case NonFatal(e) => throw new EngineException(shardId, "failed to recover from empty translog snapshot", e)
        null
      finally ref.close())

  override def skipTranslogRecovery(): Unit = ()

  override def maybePruneDeletes(): Unit = ()

  override def updateMaxUnsafeAutoIdTimestamp(newTimestamp: Long): Unit = ()

  override def getMaxSeqNoOfUpdatesOrDeletes: Long = shown.maxSeqNo

  override def advanceMaxSeqNoOfUpdatesOrDeletes(maxSeqNoOfUpdatesOnPrimary: Long): Unit = ()

  /** Unknown, as `InternalEngine` answers: the shown point changes */
  override def getRawFieldRange(field: String): ShardLongFieldRange = ShardLongFieldRange.UNKNOWN

  override def completionStats(fieldNamePatterns: String*): CompletionStats =
    completionStatsCache.get(fieldNamePatterns*)

  /** The readers Elasticsearch searches: each reader of `inner`, its soft deletes applied, wrapped in an
    * `ElasticsearchDirectoryReader`, as `ReadOnlyEngine` wraps its reader. A refresh shows `inner`'s reader (which
    * `poll` has refreshed) if it changed, wrapped and warmed first, by `prepare`, before the refresh begins. Each
    * wrapper owns one reference to the reader of `inner` it wraps, released when it closes. Closing closes `inner`
    */
  private final class SearchReaderManager(inner: AspenNrtReaderManager)
      extends ReferenceManager[ElasticsearchDirectoryReader]:
    current = wrap(inner.acquire())

    /** Wraps `reader`, taking over the reference acquired on it */
    private def wrap(reader: DirectoryReader): ElasticsearchDirectoryReader =
      try ElasticsearchDirectoryReader.wrap(new SoftDeletesDirectoryReaderWrapper(reader, Lucene.SOFT_DELETES_FIELD),
        shardId)
      catch
        case e: Throwable =>
          inner.release(reader)
          throw e

    /** The reader of `inner` under a wrapper of `wrap` */
    private def unwrap(reader: ElasticsearchDirectoryReader): DirectoryReader =
      reader.getDelegate.asInstanceOf[FilterDirectoryReader].getDelegate

    /** The reader the next refresh shows, made by `prepare`; only the refresh thread, under `refreshLock`, uses it */
    private var prepared: ElasticsearchDirectoryReader = null

    /** Makes the reader the next refresh shows, if `inner`'s differs from the shown one: wrapped (which reads the soft
      * deletes, through Aspen) and warmed. Everything that can fail happens here, before the refresh, so a failure
      * reaches no refresh listener (Lucene would run them even for a failed refresh, and Elasticsearch's
      * `RefreshListeners` would complete the locations they wait for)
      */
    def prepare(): Unit =
      discardPrepared()
      // The shown reader first: acquiring it fails on a closed manager, which must not strand `inner`'s reference
      val old = acquire()
      val (next, same) =
        try
          val n = inner.acquire()
          (n, n.eq(unwrap(old)))
        finally release(old)
      if same then inner.release(next)
      else
        try beforeWrap()
        catch
          case e: Throwable =>
            inner.release(next)
            throw e
        val wrapped = wrap(next)
        warm(wrapped)
        prepared = wrapped

    /** Releases a prepared reader no refresh took (its refresh did not run) */
    def discardPrepared(): Unit =
      val p = prepared
      prepared = null
      if p != null then p.decRef()

    /** The reader `prepare` made, or null: cannot fail */
    override protected def refreshIfNeeded(old: ElasticsearchDirectoryReader): ElasticsearchDirectoryReader =
      val p = prepared
      prepared = null
      p

    override protected def decRef(reference: ElasticsearchDirectoryReader): Unit = reference.decRef()

    override protected def tryIncRef(reference: ElasticsearchDirectoryReader): Boolean = reference.tryIncRef()

    override protected def getRefCount(reference: ElasticsearchDirectoryReader): Int = reference.getRefCount

    override protected def afterClose(): Unit = inner.close()

object AspenSearchEngine:
  val NoOperations: String = "a search replica of an Aspen index receives no operations"

  /** The default of `flushFirstTimeout` */
  val FlushFirstTimeout: FiniteDuration = 2.minutes

  /** Whether asking a shard's primary failed because it has none started where it was asked, or its node went away:
    * there may be one shortly
    */
  private def isPrimaryUnavailable(e: Throwable): Boolean =
    TransportActions.isShardNotAvailableException(e) || (ExceptionsHelper.unwrapCause(e) match
      case _: ConnectTransportException | _: NodeClosedException => true
      case _ => false)

  /** Why `acquireLastIndexCommit` gave up waiting for the primary's commit of `generation`: `newest`, the newest this
    * copy sees, is older, or the point it shows does not reach that commit's operations
    */
  private[elasticsearch] def notShown(generation: Long, newest: Long, commitMaxSeqNo: Long, shownMaxSeqNo: Long,
                                      limit: FiniteDuration): String =
    if newest < generation then
      s"the primary's commit of generation $generation did not show within $limit: the newest is $newest"
    else
      s"the operations of the primary's commit of generation $generation did not show within $limit: it holds those " +
        s"up to $commitMaxSeqNo, and this copy shows those up to $shownMaxSeqNo"

  /** How often `acquireLastIndexCommit` asks again for a flush, then looks for the commit its primary flushed */
  private val FlushedCommitPoll: FiniteDuration = 100.millis

  /** How long after a failed refresh waiting listeners' refresh is tried again, and after a failed wake the wake */
  val RetryDelay: TimeValue = TimeValue.timeValueSeconds(1)

  /** A term-and-generation listener, added when `after` refreshes had begun */
  private final case class Waiting(minPrimaryTerm: Long, after: Long, listener: ActionListener[java.lang.Long])

  /** A `maybeRefresh` call waiting for a wake, made when the shown point had changed `before` times */
  private final case class WakeWaiter(before: Long, listener: ActionListener[Engine.RefreshResult])

  /** The state of a shown point, from its user data and `SegmentInfos`: a published point's or a commit's */
  private final case class Shown(localCheckpoint: Long, maxSeqNo: Long, primaryTerm: Option[Long], generation: Long,
                                 version: Long)

  private object Shown:
    def of(reader: DirectoryReader): Shown =
      val infos = AspenNrtReaderManager.segmentInfos(reader)
      val d = CheckpointUserData.decode(infos.getUserData)
      Shown(d.localCheckpoint, d.maxSeqNo, d.primaryTerm, infos.getGeneration, infos.getVersion)

  /** A point the primary announced it published: its primary term and `SegmentInfos` version */
  private final case class Announcement(primaryTerm: Long, version: Long)

  private object Announcement:
    /** The newer of `a` (null for none) and `b`: by term, then by version */
    def newest(a: Announcement, b: Announcement): Announcement =
      if a == null || b.primaryTerm > a.primaryTerm || (b.primaryTerm == a.primaryTerm && b.version > a.version) then b
      else a
