package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.support.SubscribableListener
import org.elasticsearch.cluster.coordination.stateless.{Heartbeat, HeartbeatStore}
import org.elasticsearch.common.util.concurrent.AbstractRunnable
import org.elasticsearch.core.TimeValue
import org.elasticsearch.logging.LogManager
import org.elasticsearch.threadpool.ThreadPool

import java.util.OptionalLong
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** The master's heartbeats, in the cluster's term record, for Elasticsearch's `StoreHeartbeatService`: its store, and
  * its supplier of the current term (`currentTerm`). They only decide how soon another node stands for election; the
  * record's terms are what keeps masters apart. See "Cluster state in Aspen" in docs/Design.md. Threads:
  * `AspenTermCalls`
  *
  * @param record    see `AspenTermCalls`
  * @param frequency how often the service writes a heartbeat
  */
final class AspenHeartbeatStore(record: () => Future[AspenTermRecord], frequency: FiniteDuration,
                                threadPool: ThreadPool)(using ExecutionContext) extends HeartbeatStore:
  import AspenHeartbeatStore.log

  private val calls = AspenTermCalls(record, threadPool)

  /** The longest a single attempt or read takes. Aspen may leave a transaction undecided for 22 s, so an attempt is
    * given up and overlapped by the next one
    */
  private val attemptLimit = frequency / 3

  private val retryPause = frequency / 15

  /** Writes a heartbeat, trying again for up to `frequency` before it fails, as the master stands down then. By that
    * time the previous heartbeat is about to expire. `TermSuperseded` is final. Each attempt records its own time, not
    * that of the first: a heartbeat that succeeds late must not be recorded as already old.
    *
    * An attempt given up may still commit, harmlessly: every write requires the revision it read, so an old attempt
    * cannot follow a newer heartbeat or a claim, and it can only record this term. Retries may go on for up to
    * `frequency` after `StoreHeartbeatService.stop()`, as harmlessly: they end at the next claim, and until then only
    * keep other candidates waiting that much longer
    */
  override def writeHeartbeat(heartbeat: Heartbeat, listener: ActionListener[Void]): Unit =
    val result = new SubscribableListener[Void]
    result.addListener(listener, threadPool.generic(), threadPool.getThreadContext)
    val start = threadPool.relativeTimeInMillis

    def elapsed: Long = threadPool.relativeTimeInMillis - start

    def left: FiniteDuration = frequency - elapsed.millis

    def attempt(): Unit =
      val millis = heartbeat.absoluteTimeInMillis + elapsed
      calls(attemptLimit.min(left), new ActionListener[Void]:
        override def onResponse(ignored: Void): Unit = result.onResponse(null)
        override def onFailure(e: Exception): Unit =
          if e.isInstanceOf[TermSuperseded] || left <= retryPause then
            result.onFailure(e)
          else
            log.debug(s"a heartbeat at term ${heartbeat.term} failed and is tried again", e)
            try threadPool.schedule(retry(e), TimeValue.timeValueMillis(retryPause.toMillis), threadPool.generic())
            catch case rejected: Exception => result.onFailure(rejected)
      ): (r, limit) =>
        r.heartbeat(heartbeat.term, millis, limit).map[Void](_ => null)

    /** The next attempt. It may start late, with no time left: the heartbeat then fails with `last`. The service writes
      * no more heartbeats until this one ends, so whatever keeps the attempt from starting, a rejection included, fails
      * it. A plain `Runnable` would be dropped if rejected when due
      */
    def retry(last: Exception): AbstractRunnable =
      new AbstractRunnable:
        override protected def doRun(): Unit =
          if left <= Duration.Zero then
            result.onFailure(last)
          else
            try attempt()
            catch case NonFatal(e) => result.onFailure(AspenTermCalls.asException(e))
        override def onFailure(e: Exception): Unit = result.onFailure(e)

    attempt()

  /** The last heartbeat, whatever its term, or null if there never was one. A claim leaves it as it is, so until the
    * claimant's first heartbeat other candidates may still stand
    */
  override def readLatestHeartbeat(listener: ActionListener[Heartbeat]): Unit =
    calls(attemptLimit, listener): (r, limit) =>
      r.read(limit).map: state =>
        if state.heartbeatTerm == 0 then
          null
        else
          new Heartbeat(state.heartbeatTerm, state.heartbeatMillis)

  /** The current term, for `StoreHeartbeatService`, or empty if it cannot be read: the service then asks again after
    * half a heartbeat interval, for as long as it takes. So an idle master outlasts an Aspen outage unless another
    * claims a term, while one that has a state to write fails to commit it and stands down
    */
  def currentTerm(listener: ActionListener[OptionalLong]): Unit =
    calls(attemptLimit, listener.delegateResponse: (l, e) =>
      log.warn(s"cannot read the cluster's term record, so no heartbeat is written; trying again: $e")
      l.onResponse(OptionalLong.empty())
    ): (r, limit) =>
      r.read(limit).map(state => OptionalLong.of(state.term))

object AspenHeartbeatStore:
  private val log = LogManager.getLogger(classOf[AspenHeartbeatStore])
