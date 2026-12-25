package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.lucene.store.{Directory, FilterDirectory}
import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.support.ContextPreservingActionListener
import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.cluster.routing.{RecoverySource, ShardRouting}
import org.elasticsearch.common.util.concurrent.AbstractRunnable
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.IndexSettings
import org.elasticsearch.index.shard.{IndexShard, IndexShardState, ShardId}
import org.elasticsearch.logging.LogManager
import org.elasticsearch.threadpool.ThreadPool

import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*
import scala.util.{Success, Try}
import scala.util.control.NonFatal

/** `aspen.mirror.serve_first: false` on a hot node: a peer recovery target (a new replica, or a relocation target,
  * replica or primary) of an open Aspen index waits, up to `waitFor()` (`AspenNodeSettings.effectiveWait`, read at
  * each wait as it follows the dynamic `indices.recovery.recovery_activity_timeout`), for its local mirror to hold the
  * commit it shows, so that it serves from local files from the start and a relocation hands off only once its copy
  * is local. Past the wait, or while the free-space floor holds the download back, it serves anyway, reading remotely,
  * and logs a warning: the setting is a preference, never a failed recovery. Promotion and a primary's recovery from
  * its store never wait (neither is a peer recovery). See "Serve-first off is a preference, not a guarantee" in
  * docs/Design.md.
  *
  * Every Aspen peer recovery runs through one of the plugin's two recovery actions, which call `beforeServing`:
  * `TransportAspenReplicaRecoveryAction` before it opens the engine (it contacts no source), and
  * `TransportAspenPrimaryRelocationAction` on the target before it sends its start request to the source. Not later:
  * the target of a primary relocation runs its pre-recovery listeners only after the source has swapped its engine to
  * one that refuses writes, so a wait there would block the index's writes for its whole length. Before the source is
  * contacted only the recovery activity timeout applies, which `effectiveWait` stays a minute under.
  *
  * The wait awaits the shard's pending open without blocking (ending at once if the shard abandons it), then polls
  * `waitUntilLocal` in steps on the generic pool: each step holds a generic thread for up to `PollStep`, and the thread
  * is free between steps, which are rescheduled. It completes the listener once the copy is local, the floor holds,
  * the wait is overdue, the shard is closed or its recovery cancelled. It never fails the listener for these: once it
  * completes, the action's own check (`ensureRecoveryNotCancelled`) fails a cancelled recovery. Only a step the
  * closing node rejects fails it (`step`).
  *
  * Each step first nudges the mirror with a `listAll`, which refreshes it, retrying a failed download once its
  * back-off has passed (lucene-aspen's `docs/Design.md`, "Refresh"): a step of `PollStep` ends before
  * `waitUntilLocal`'s own nudge, which comes only after a second of waiting, so without it the wait would rely on the
  * mirror's own retry alone.
  *
  * @param enabled  whether this node's copies wait: a hot node (one whose shards mirror) with serve-first off
  * @param waitFor  the longest wait, read at each wait
  */
final class AspenServeFirstWait(enabled: Boolean, waitFor: () => FiniteDuration, threadPool: ThreadPool):
  import AspenServeFirstWait.*

  /** Completes `listener` at once unless `shard` waits (`waits`); otherwise once its local copy is complete, or the
    * wait ends otherwise (see the class comment). Never blocks the calling thread
    */
  def beforeServing(shard: IndexShard, listener: ActionListener[Void]): Unit =
    if !waits(enabled, shard.routingEntry(), shard.indexSettings()) then
      listener.onResponse(null)
    else
      val wait = waitFor()
      // From now, not from the open: the recovery's activity timeout counts from its start
      val deadline = wait.fromNow
      val ended = () => shard.state() == IndexShardState.CLOSED || shard.isRecoveryCancellationRequested
      val l = ContextPreservingActionListener.wrapPreservingContext(ActionListener.notifyOnce(listener),
        threadPool.getThreadContext)
      def poll(dir: Directory): Unit =
        FilterDirectory.unwrap(dir) match
          case aspen: AspenDirectory => await(shard.shardId, DirectoryCopy(aspen), wait, deadline, ended, l)
          case _ => l.onResponse(null)
      Try(FilterDirectory.unwrap(shard.store().directory())) match
        case Success(pending: AspenPendingDirectory) => afterOpen(pending, poll, l)
        case Success(dir) => fork(l, () => poll(dir))
        case _ => l.onResponse(null)

  /** Runs `poll` with `pending`'s directory once it opens, on the generic pool; completes `listener` instead once the
    * open fails (the recovery's to report, as it uses the directory) or the shard abandons it (closed while its open
    * is pending: the wait ends at once rather than at the open's bound, holding the recovery no longer)
    */
  private[elasticsearch] def afterOpen(pending: AspenPendingDirectory, poll: Directory => Unit,
                                       listener: ActionListener[Void]): Unit =
    pending.openedOrAbandoned.onComplete(opened =>
      fork(listener, () => opened.fold(_ => listener.onResponse(null), poll)))(using ExecutionContext.parasitic)

  /** Waits up to `wait` until `copy` is local, as `beforeServing` does once the shard's directory is open */
  private[elasticsearch] def await(shardId: ShardId, copy: LocalCopy, wait: FiniteDuration, ended: () => Boolean,
                                   listener: ActionListener[Void]): Unit =
    val deadline = wait.fromNow
    val l = ActionListener.notifyOnce(listener)
    fork(l, () => await(shardId, copy, wait, deadline, ended, l))

  /** One step of the wait, on the generic pool: polls `copy` for at most `PollStep`, then ends the wait or schedules
    * the next step
    */
  private def await(shardId: ShardId, copy: LocalCopy, wait: FiniteDuration, deadline: Deadline,
                    ended: () => Boolean, listener: ActionListener[Void]): Unit =
    val done =
      try
        copy.nudge()
        val step = deadline.timeLeft.max(Duration.Zero).min(PollStep)
        val start = System.nanoTime()
        val local = copy.waitUntilLocal(step)
        // `waitUntilLocal` returns false before its timeout only when the floor holds the download back, or on close;
        // the last step's is the wait's own deadline, a time limit whenever it returns. Timed, because the mirror's own
        // `LocalMirror.heldByFloor` is out of reach: lucene-aspen's public API (`AspenDirectory`) does not expose it
        val floor = !local && (System.nanoTime() - start).nanos < step && !deadline.isOverdue()
        if local then
          log.debug(s"$shardId: its local copy is complete; it serves from local files")
          true
        else if ended() then
          log.debug(s"$shardId: closed, or its recovery cancelled, while waiting for its local copy")
          true
        else if floor || deadline.isOverdue() then
          val reason =
            if floor then "the free-space floor (the high disk watermark) holds the download back"
            else s"its wait reached the time limit of ${wait.toMillis} ms (aspen.mirror.wait_timeout, at most one " +
              "minute under indices.recovery.recovery_activity_timeout)"
          log.warn(s"$shardId: aspen.mirror.serve_first is false, but this copy serves before it is local: " +
            s"$reason. About ${copy.remoteBytes.fold("an unknown number of")(_.toString)} bytes are read from " +
            "Aspen until the download completes")
          true
        else false
      catch
        // Serves rather than fails
        case e: Exception =>
          log.warn(s"$shardId: the wait for its local copy failed; it serves before it is local", e)
          true
    if done then
      listener.onResponse(null)
    else
      // A rejection by the closing node, of the schedule or of the step when it is due, fails the listener
      try threadPool.schedule(step(listener, () => await(shardId, copy, wait, deadline, ended, listener)), StepPause,
        threadPool.generic())
      catch case e: Exception => listener.onFailure(e)

  /** Runs `body` on the generic pool; a rejection fails `listener` */
  private def fork(listener: ActionListener[Void], body: () => Unit): Unit =
    try threadPool.generic().execute(step(listener, body))
    catch case e: Exception => listener.onFailure(e)

  /** `body` as an `AbstractRunnable`: a rejection, or a failure `body` lets through, fails `listener`. As a plain
    * `Runnable`, a scheduled step rejected by a shut-down executor would be dropped (`ThreadPool.schedule` logs it at
    * debug), leaving the listener incomplete. Today's generic pool queues rather than rejects after shutdown, and the
    * scheduler discards delayed steps when it shuts down, so a wait under way as the node closes may still never
    * complete its listener: the recovery ends with the node (crash-only)
    */
  private def step(listener: ActionListener[Void], body: () => Unit): AbstractRunnable =
    new AbstractRunnable:
      override protected def doRun(): Unit = body()
      override def onFailure(e: Exception): Unit = listener.onFailure(e)

object AspenServeFirstWait:
  private val log = LogManager.getLogger(classOf[AspenServeFirstWait])

  /** The longest step of a wait: how long each poll of `waitUntilLocal` holds a generic thread, and how late a closed
    * shard or a cancelled recovery is noticed (the recovery holds the shard's store open while it waits, so the
    * directory alone would not end the wait)
    */
  val PollStep: FiniteDuration = 1.second

  /** The pause between two steps, in which the generic thread is free */
  private val StepPause: TimeValue = TimeValue.timeValueMillis(100)

  /** What a wait polls: a shard's local copy */
  private[elasticsearch] trait LocalCopy:
    /** As `AspenDirectory.waitUntilLocal`: false before `timeout` only when the floor holds the download, or closed */
    def waitUntilLocal(timeout: FiniteDuration): Boolean
    /** The bytes still remote, best effort */
    def remoteBytes: Option[Long]
    /** Lets a failed download be retried once its back-off has passed; never throws */
    def nudge(): Unit = ()

  /** An `AspenDirectory`'s local copy */
  private final class DirectoryCopy(dir: AspenDirectory) extends LocalCopy:
    override def waitUntilLocal(timeout: FiniteDuration): Boolean = dir.waitUntilLocal(timeout)

    /** A `listAll`, which refreshes the mirror (a closed directory refuses it) */
    override def nudge(): Unit =
      try dir.listAll()
      catch case NonFatal(_) => ()

    /** The total length of the directory's files less `localBytes` */
    override def remoteBytes: Option[Long] =
      try
        val total = dir.listAll().iterator.map(name => Try(dir.fileLength(name)).getOrElse(0L)).sum
        Some(math.max(0L, total - dir.localBytes))
      catch case NonFatal(_) => None

  /** Whether the copy `routing` recovers waits on a node where `enabled` (hot, serve-first off): a peer recovery target
    * (a replica, or a relocation target, replica or primary) of an open Aspen index. Not an index-only primary: it
    * has no mirror to wait for
    */
  def waits(enabled: Boolean, routing: ShardRouting, indexSettings: IndexSettings): Boolean =
    enabled && routing.isSearchable && AspenStoreSettings.Enabled.get(indexSettings.getSettings) &&
      indexSettings.getIndexMetadata.getState == IndexMetadata.State.OPEN &&
      routing.recoverySource != null && routing.recoverySource.getType == RecoverySource.Type.PEER &&
      (!routing.primary || routing.isRelocationTarget)
