package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenNrtPublisher, Prewarm, PrewarmOptions, WriterFenced}
import org.apache.lucene.index.{DirectoryReader, FilterDirectoryReader, IndexWriter, IndexWriterConfig, SegmentInfos}
import org.apache.lucene.search.ReferenceManager
import org.apache.lucene.store.Directory
import org.elasticsearch.action.ActionListener
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader
import org.elasticsearch.index.engine.{ElasticsearchReaderManager, Engine, EngineConfig, InternalEngine}
import org.elasticsearch.index.translog.Translog

import java.util.concurrent.{ExecutorService, Executors}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.compiletime.uninitialized
import scala.util.control.NonFatal

/** The engine of an Aspen primary: Elasticsearch's `InternalEngine`, whose every internal refresh also publishes the
  * writer's point as the index's NRT checkpoint (`AspenNrtPublisher`), which search replicas on other nodes open in
  * place. Every external refresh runs an internal one first, and a flush refreshes internally, so each refresh a caller
  * sees has published before it returns. Each point's user data carries `CheckpointUserData`: the processed local
  * checkpoint captured before the refresh (every operation up to it is in the point) and the primary term at the
  * publish. Every commit carries the primary term too (`getCommitExtraUserData`), so whichever of the two a replica
  * shows has its term.
  *
  * Nothing is published until the engine's translog recovery is done (`pendingTranslogRecovery`): the publisher is
  * built, which publishes the writer's point, at the first internal refresh after it. Until then the writer holds only
  * the last commit and the part of the translog replayed so far, which may be far behind the point the previous writer
  * published; as checkpoints are ordered by writer epoch, replicas would show it in place of that point.
  *
  * A `WriterFenced` publish (another writer took `write.lock`) fails the engine and is rethrown, failing the refresh;
  * any other publish failure is logged and leaves the refresh successful, the next refresh publishing again. Until it
  * has, `refreshNeeded` is true, so a quiet primary's scheduled refresh still runs and retries. The publisher is
  * closed first on close and on failure; a publish failing once the engine is stopping is logged at debug. Nothing
  * depends on the close: the publisher's holds are in the writer, and vanish with it.
  *
  * `createWriter` and `createInternalReaderManager` run inside `InternalEngine`'s constructor, before this class's own
  * initialisers: the fields they set are `uninitialized` (no initialiser resets them), and the publishing state lives
  * in the listener, built there. Other writers are fenced by `AspenEngineFactory` before this constructor runs.
  *
  * Each refresh of searches' readers (the EXTERNAL reference manager) that brings new segments also warms them
  * (`warm`, within the shard directory's `prewarm` limits), after publishing, so replicas are not held up. The warm
  * runs in the internal reader manager's refresh, which `InternalEngine`'s external manager runs on the same thread
  * before it swaps the new reader in, so searches never see the new segments cold; internal-only refreshes (flushes,
  * realtime gets, version lookups), a hand-off's refresh (`flushAndPublish`) and refreshes while translog recovery is
  * pending do not warm. The first warm, of
  * the whole index, runs in the background (see `warmNewSegments`). With warming disabled no listener is registered.
  * Ported from lucene-aspen-opensearch's `AspenPrimaryEngine`; see docs/Design.md, "Caches and warming"
  *
  * Each publish that succeeds and publishes a point announces it, while the shard has a search copy
  * (`searchCopies`), through `announce(term, version)`: the term written in the point's user data and its
  * `SegmentInfos.getVersion`, which search replicas compare with the point they show. `AspenNrtPublisher` publishes
  * only when the writer's reader changed and says nothing of it, so the user-data callback, run once per point inside
  * the publish, records the point, and the engine announces it after the publish returns (its record committed). A
  * refresh with nothing new announces nothing; a failed publish announces nothing, and its retry announces once it
  * succeeds; a fenced one announces nothing. The announcement runs outside the publish's failure handling: one that
  * throws is logged at debug and leaves the publish successful, not retried. `announce` (an `AspenAnnouncer`'s, from
  * `AspenEngineFactory`) never blocks: the refresh never waits on the replicas. See
  * docs/superpowers/specs/2026-12-21-pushed-refreshes-design.md
  *
  * While nobody searches the shard, the primary skips scheduled refreshes once every search copy has consented to being
  * held back (`allowSearchIdleOptimization`, `AspenHoldBack`); a held copy that is searched wakes the primary first
  * (`wake`). See docs/superpowers/specs/2026-12-25-group-wide-search-idling-design.md
  *
  * @param holdBack which search copies have consented to being held back; this engine's own
  * @param warm warms a new reader's segments that the previous reader did not have (`Prewarm.warm`; tests record
  *             the calls)
  * @param searchCopies the allocation ids of the shard's assigned search copies, `None` if the shard is missing from
  *                     the cluster state: the primary may go search-idle only once each has consented, and its
  *                     publishes are announced unless there are none
  * @param announce announces a published point's (primary term, version) to the shard's search replicas; must never
  *                 block or throw
  */
final class AspenPrimaryEngine(config: EngineConfig, holdBack: AspenHoldBack,
                               warm: AspenPrimaryEngine.Warm = Prewarm.warm,
                               searchCopies: () => Option[Set[String]] = () => None,
                               announce: (Long, Long) => Unit = (_, _) => ())
    extends InternalEngine(config):
  import AspenPrimaryEngine.PublishedPoint

  /** The engine's `IndexWriter`, kept by `createWriter` */
  private var writer: IndexWriter = uninitialized

  /** Publishes on each internal refresh; set by `createInternalReaderManager` */
  private var publishing: Publishing = uninitialized

  /** Tests: runs as each point is published, before its record is written; an exception fails that publish */
  @volatile private[elasticsearch] var beforePublish: () => Unit = () => ()

  /** The last internal reader warmed, referenced (acquired) until a newer one replaces it or the engine stops; null
    * before the first warm. Taken with `getAndSet` by whoever releases it, so it is released exactly once
    */
  private val lastWarmed = AtomicReference[ElasticsearchDirectoryReader](null)

  /** Whether this thread is running a refresh of the EXTERNAL reference manager (searches' readers), which refreshes
    * the internal manager first: only those internal refreshes warm
    */
  private val searchRefresh: ThreadLocal[java.lang.Boolean] = ThreadLocal.withInitial(() => java.lang.Boolean.FALSE)

  /** Whether this thread is readying the primary for a hand-off or an engine reset (`flushAndPublish`), with
    * operations blocked: its refreshes do not warm, as the primary is about to give up its writer and every warm would
    * only lengthen the pause. Searches' next refresh warms what they brought if the hand-off is aborted
    */
  private val handingOff: ThreadLocal[java.lang.Boolean] = ThreadLocal.withInitial(() => java.lang.Boolean.FALSE)

  /** The shard directory's warming limits */
  private val prewarm: PrewarmOptions = AspenTranslogProvider.aspenDirectoryOf(engineConfig.getStore).options.prewarm

  if prewarm.enabled then
    getReferenceManager(Engine.SearcherScope.EXTERNAL).addListener(new ReferenceManager.RefreshListener:
      override def beforeRefresh(): Unit = searchRefresh.set(java.lang.Boolean.TRUE)

      override def afterRefresh(didRefresh: Boolean): Unit = searchRefresh.set(java.lang.Boolean.FALSE)
    )
    val internal = getReferenceManager(Engine.SearcherScope.INTERNAL)
    internal.addListener(new ReferenceManager.RefreshListener:
      override def beforeRefresh(): Unit = ()

      override def afterRefresh(didRefresh: Boolean): Unit =
        if searchRefresh.get && !handingOff.get && !stopping && !pendingTranslogRecovery() then
          warmNewSegments(internal)
    )

  /** Whether the engine has begun to close or fail: no warm starts, and the last reader warmed is released */
  private def stopping: Boolean = publishing == null || publishing.stopping

  /** Warms the internal reader's segments that the last reader warmed did not have, then keeps it as the last one.
    * Runs inside the internal reader manager's refresh, within a refresh of the external one, after publishing. The
    * first warm (no reader warmed yet: the whole index) runs in the background, holding its own reference to the
    * reader, so a promotion or relocation hand-off, whose engine swap refreshes, never waits for it; later warms run
    * here, before the external manager shows the reader. The previous reader needs no reference of its own: it is the
    * external manager's current reader, which the external refresh running this holds until it returns. An
    * interrupted warm keeps the thread's interrupt and is skipped (the new segments stay cold); any other failure of a
    * warm run here (lucene-aspen's `Prewarm` logs its own; `AlreadyClosedException` from a closing directory
    * propagates) releases the reader and propagates
    */
  private def warmNewSegments(internal: ReferenceManager[ElasticsearchDirectoryReader]): Unit =
    val current = internal.acquire()
    val previous = lastWarmed.get
    if current eq previous then
      internal.release(current)
    else
      if previous == null then
        current.incRef() // the background warm's own reference, released when it is done
        try
          AspenPrimaryEngine.firstWarms.execute: () =>
            try warm(FilterDirectoryReader.unwrap(current), None, prewarm)
            catch case e: Throwable => logger.debug(s"The first warm of $shardId failed", e)
            finally current.decRef()
        catch
          case e: Throwable =>
            current.decRef()
            internal.release(current)
            throw e
      else
        try warm(FilterDirectoryReader.unwrap(current), Some(FilterDirectoryReader.unwrap(previous)), prewarm)
        catch
          case e: InterruptedException =>
            Thread.currentThread().interrupt()
            logger.debug(s"A warm of $shardId was interrupted; its new segments stay cold", e)
          case e: Throwable =>
            internal.release(current)
            throw e
      Option(lastWarmed.getAndSet(current)).foreach(releaseWarmed)
      if stopping then releaseLastWarmed()

  /** Releases the last reader warmed, if any; called once the engine stops */
  private def releaseLastWarmed(): Unit = Option(lastWarmed.getAndSet(null)).foreach(releaseWarmed)

  /** Releases a reader taken as the last one warmed. Never fails: a failure closing it is logged */
  private def releaseWarmed(r: ElasticsearchDirectoryReader): Unit =
    try r.decRef()
    catch case e: Exception => logger.debug(s"Releasing a warmed reader of $shardId", e)

  override protected def createWriter(directory: Directory, iwc: IndexWriterConfig): IndexWriter =
    val w = super.createWriter(directory, iwc)
    writer = w
    w

  override protected def createInternalReaderManager(reader: ElasticsearchDirectoryReader)
    : ElasticsearchReaderManager =
    val manager = super.createInternalReaderManager(reader)
    val p = new Publishing
    publishing = p
    manager.addListener(p)
    manager

  /** `InternalEngine`'s, plus the primary term, so every commit carries it */
  override protected def getCommitExtraUserData(localCheckpoint: Long): java.util.Map[String, String] =
    val data = new java.util.HashMap[String, String](super.getCommitExtraUserData(localCheckpoint))
    data.put(CheckpointUserData.PrimaryTermKey, engineConfig.getPrimaryTermSupplier.getAsLong.toString)
    data

  /** The publishing state and the internal reader manager's listener that publishes. Built inside `InternalEngine`'s
    * constructor, so it reads only what `Engine`'s constructor has set
    */
  private final class Publishing extends ReferenceManager.RefreshListener:
    private val directory: AspenDirectory = AspenTranslogProvider.aspenDirectoryOf(engineConfig.getStore)

    /** Set once the engine begins to close or fail: publishing stops, and its failures are logged at debug */
    @volatile var stopping = false

    /** The processed local checkpoint the next publish records, captured in `beforeRefresh` */
    @volatile private var localCheckpoint: Long = 0L

    /** Whether the last publish failed, so the next refresh publishes even if the engine's reader is unchanged */
    @volatile private var retry = false

    /** Whether a failed publish waits for the next refresh to publish again */
    def retryPending: Boolean = retry && !stopping

    /** Whether the last refresh published the writer's point: publishing has not stopped, the publisher is built, and
      * no publish failed since (no retry pending)
      */
    def published: Boolean = !stopping && !retry && synchronized(publisher != null)

    /** Built at the first refresh once translog recovery is done; null until then. Guarded by `this` */
    private var publisher: AspenNrtPublisher = null

    /** The newest point published, set only once its publish has succeeded; `None` before the first */
    @volatile private var newest: Option[PublishedPoint] = None

    /** The newest point published; one whose publish failed is not */
    def lastPublished: Option[PublishedPoint] = newest

    /** The point the current publishing call published, set by `userData` as it writes the point; cleared before each
      * call, so it is set after one only if that call published a point. Guarded by `this`
      */
    private var publishedPoint: Option[PublishedPoint] = None

    override def beforeRefresh(): Unit = localCheckpoint = getProcessedLocalCheckpoint

    override def afterRefresh(didRefresh: Boolean): Unit =
      if didRefresh || retry || synchronized(publisher == null) then publish()

    /** The user data of the point being published, `infos`; records its term and version (`publishedPoint`). Runs
      * inside a publishing call, with `this` held
      */
    private def userData(infos: SegmentInfos): java.util.Map[String, String] =
      beforePublish()
      val term = engineConfig.getPrimaryTermSupplier.getAsLong
      publishedPoint = Some(PublishedPoint(term, infos.getVersion))
      CheckpointUserData.encode(localCheckpoint, term)

    /** Publishes the writer's newest point, building the publisher (which publishes it) on the first call once
      * translog recovery is done, then announces the point, if one was published and the shard has a search copy.
      * Runs inside the internal reader manager's refresh, after `beforeRefresh`. A failed publish announces nothing;
      * its retry publishes, and so announces, again. A failing announcement (`searchCopies` or `announce` throwing)
      * is logged at debug and leaves the publish successful: it is not retried
      */
    private def publish(): Unit =
      if !stopping && !pendingTranslogRecovery() then
        val point =
          try
            val p = synchronized:
              publishedPoint = None
              if publisher == null then
                if !stopping then publisher = new AspenNrtPublisher(writer, directory, Some(userData))
              else
                publisher.publish()
              publishedPoint.foreach(p => newest = Some(p))
              publishedPoint
            retry = false
            p
          catch
            case e: Exception if stopping || isClosed.get =>
              logger.debug(s"Publishing the NRT checkpoint of $shardId failed while the engine is closing", e)
              None
            case e: WriterFenced =>
              retry = true
              failEngine("the NRT checkpoint publish was fenced: another writer took over the index", e)
              // Deliberate: the refresh fails too, so its caller sees the fence. failEngine has logged the failure,
              // and the caller may log it again
              throw e
            case e: Exception =>
              // A lost lease surfaces as WriterFenced (above); an IllegalStateException that the lock is "not held"
              // arises only once the engine is closed, which the guard above covers. Anything else (an Aspen I/O
              // failure) is transient: the next refresh publishes again
              retry = true
              logger.warn(s"Publishing the NRT checkpoint of $shardId failed; the next refresh publishes again", e)
              None
        // Outside the publish's try: the point is published, so a failure here must not mark it failed and retried
        point.foreach: p =>
          try
            if searchCopies().forall(_.nonEmpty) then announce(p.primaryTerm, p.version)
          catch
            case NonFatal(e) => logger.debug(s"Announcing the published point of $shardId failed", e)

    /** Stops publishing and closes the publisher, if built. Never fails: a failure is logged at debug */
    def close(): Unit =
      stopping = true
      synchronized:
        if publisher != null then
          try publisher.close()
          catch case e: Exception => logger.debug(s"Closing the NRT publisher of $shardId", e)

  /** Stops publishing and warming; `publishing` is null if `InternalEngine`'s constructor failed before building it,
    * and `lastWarmed` if it failed before this class's initialisers ran
    */
  private def closePublisher(): Unit =
    if publishing != null then publishing.close()
    if lastWarmed != null then releaseLastWarmed()

  override def close(): Unit =
    closePublisher()
    super.close()

  /** Flushes (which publishes) and closes, then closes the publisher */
  override def flushAndClose(): Unit =
    try super.flushAndClose()
    finally closePublisher()

  override def failEngine(reason: String, failure: Exception): Unit =
    closePublisher()
    super.failEngine(reason, failure)

  /** Readies the primary to be handed off to a relocation target, before its store is marked (`AspenHandoffs`) and
    * `IndexShard.resetEngine` swaps the engine for an `AspenSearchEngine`: flushes, which commits the writer, and
    * refreshes, which publishes its point, so the commit and the published point hold every operation and the target
    * starts with nothing to replay. Fails `IllegalStateException` if a publish failed and waits to be retried, or
    * nothing is published yet (translog recovery pending): the search engine would then show less than the writer
    * holds. A refusal here is an abort before the swap: the engine is untouched, keeps its writer and takes writes.
    * Runs with operations blocked
    */
  def prepareForHandoff(): Unit = flushAndPublish("the hand-off is aborted and the primary keeps its writer")

  /** The pre-flush of a primary relocation, run before `IndexShard.relocated` blocks operations, so the hand-off's own
    * flush (`prepareForHandoff`, with every permit held) has only what arrived meanwhile left to do: a flush, not
    * forced, and a refresh, which publishes and warms as any refresh. Unlike `prepareForHandoff` it refuses nothing: a
    * failed publish waits to be retried, and `prepareForHandoff` checks it under the block
    */
  def prepareForRelocation(): Unit =
    flush(false, true)
    refresh("prepare-for-relocation")

  /** The same check as `prepareForHandoff`, run again by `IndexShard.resetEngine` as a backstop just before the swap.
    * Elasticsearch fails the shard on any exception from here ("unable to reset engine"), so a refusal at this point is
    * not retried: it fails the primary, which the cluster then reallocates at a higher term
    */
  override def prepareForEngineReset(): Unit =
    flushAndPublish("the engine reset fails the shard")

  /** Flushes and refreshes, without warming (`handingOff`), then fails `IllegalStateException` unless the refresh's
    * point is published; `consequence` says what the refusal does to the shard
    */
  private def flushAndPublish(consequence: String): Unit =
    handingOff.set(java.lang.Boolean.TRUE)
    try
      flush(true, true)
      refresh("prepare-for-handoff")
    finally handingOff.set(java.lang.Boolean.FALSE)
    if publishing == null || !publishing.published then
      throw new IllegalStateException(
        s"cannot hand off: the last refresh of $shardId did not publish its point to Aspen; $consequence")

  /** `InternalEngine`'s, or a failed publish waits to be retried: a primary with nothing new to show would otherwise
    * skip its scheduled refreshes, and its replicas would lag until the next write
    */
  override def refreshNeeded(): Boolean =
    super.refreshNeeded() || (publishing != null && publishing.retryPending)

  /** Whether this scheduled refresh may be skipped if nobody searches the primary. The primary's idleness counts only
    * searches on the primary, while its search replicas show only what it publishes, which it does at refresh, so:
    *
    *   - without an assigned search copy (`searchCopies`), true: nothing reads its published points but its own
    *     searches, and Elasticsearch's search-idle applies as for any primary;
    *   - with an explicit `index.refresh_interval`, which asks for refreshes on schedule even when idle, false, asking
    *     nobody;
    *   - with the shard missing from the cluster state, false, asking nobody: its copies are unknown;
    *   - otherwise, true once every copy has consented to being held back (`AspenHoldBack`): each then wakes this
    *     primary (`wake`) before it shows a search anything. Until then false, asking those due to be asked, so the
    *     refresh runs, and a later one is skipped. It never waits for an answer.
    *
    * An idle primary refreshes at the next search on it, `wait_for` write, explicit refresh or wake. A publish waiting
    * to be retried waits too, until the first scheduled refresh after the next search (a search with nothing new to
    * show refreshes nothing, but ends the idleness) or one of the others. A search copy added later has not consented,
    * so makes the next scheduled refresh run, publishing what was held back. A primary with nothing new to show still
    * skips the refresh (`refreshNeeded`)
    */
  override def allowSearchIdleOptimization(): Boolean =
    searchCopies() match
      // With no copies it holds at once, forgetting those that left
      case Some(copies) if copies.isEmpty || !engineConfig.getIndexSettings.isExplicitRefresh =>
        holdBack.allHeld(copies)
      case _ => false

  /** Wakes the primary for `copy` (an allocation id), a held search copy that is being searched, or one being
    * recovered, whose engine opens next (it has given no consent to drop): drops its consent, then refreshes, blocking,
    * which publishes every operation processed before the refresh began, and answers the newest published point, which
    * the copy then shows. The consent goes first, so a write that this refresh misses is published by the next
    * scheduled one; it stays dropped if the wake fails. Fails `IllegalStateException` if the refresh's point is not
    * published (its publish failed and waits to be retried, or translog recovery is pending), and as `refresh` does if
    * the engine is closed: the copy stays held, and tries again
    */
  def wake(copy: String): PublishedPoint =
    holdBack.woken(copy)
    refresh("search-replica-wake")
    // `published` first: a concurrent refresh may publish in between, and the point read must then be its newer one
    val point = if publishing.published then publishing.lastPublished else None
    point.getOrElse:
      throw new IllegalStateException(
        s"cannot wake $shardId for search copy $copy: its last refresh did not publish its point to Aspen")

  /** Completes `listener` at once with the last commit's generation, where `InternalEngine` waits for a flush to cover
    * `location`: there, only a commit shows an operation to search copies, but here a refresh does, by publishing. Its
    * only caller is Elasticsearch's `PostWriteRefresh`, for a `refresh=wait_for` write to an unsearchable primary (a
    * separated index's), once `location` has been refreshed, and so published. The generation is what it sends the
    * search replicas, which ignore it: they show the newest published point. Fails the listener if the engine is closed
    */
  override def addFlushListener(location: Translog.Location, listener: ActionListener[java.lang.Long]): Unit =
    ActionListener.completeWith(listener, () =>
      ensureOpen()
      java.lang.Long.valueOf(getLastCommittedSegmentInfos.getGeneration))

object AspenPrimaryEngine:
  /** A published point, as announced to search replicas: the primary term in its user data and its
    * `SegmentInfos.getVersion`
    */
  final case class PublishedPoint(primaryTerm: Long, version: Long)

  /** Warms a new reader's segments that the previous reader (if any) did not have, within the options' limits */
  type Warm = (DirectoryReader, Option[DirectoryReader], PrewarmOptions) => Unit

  /** Runs each engine's first warm (of the whole index) off the refresh thread: daemon threads named
    * `aspen-first-warm-<n>`, made as needed and dropped when idle. Each returns within about the warm's timeout;
    * nothing needs them on close
    */
  private val firstWarms: ExecutorService =
    val count = AtomicInteger()
    Executors.newCachedThreadPool: r =>
      val t = new Thread(r, s"aspen-first-warm-${count.incrementAndGet()}")
      t.setDaemon(true)
      t
