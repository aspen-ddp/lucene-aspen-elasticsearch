package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.support.SubscribableListener
import org.elasticsearch.cluster.coordination.stateless.{Heartbeat, HeartbeatStore}
import org.elasticsearch.core.TimeValue
import org.elasticsearch.logging.LogManager
import org.elasticsearch.threadpool.ThreadPool

import java.util.OptionalLong
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}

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
    * time the previous heartbeat is about to expire. `TermSuperseded` is final.
    *
    * An attempt given up may still commit, harmlessly: every write requires the revision it read, so an old attempt
    * cannot follow a newer heartbeat or a claim, and it can only record this term
    */
  override def writeHeartbeat(heartbeat: Heartbeat, listener: ActionListener[Void]): Unit =
    val result = new SubscribableListener[Void]
    result.addListener(listener, threadPool.generic(), threadPool.getThreadContext)
    val end = threadPool.relativeTimeInMillis + frequency.toMillis

    def left: FiniteDuration = (end - threadPool.relativeTimeInMillis).millis

    def attempt(): Unit =
      calls(attemptLimit.min(left), new ActionListener[Void]:
        override def onResponse(ignored: Void): Unit = result.onResponse(null)
        override def onFailure(e: Exception): Unit =
          if e.isInstanceOf[TermSuperseded] || left <= retryPause then
            result.onFailure(e)
          else
            log.debug(s"a heartbeat at term ${heartbeat.term} failed and is tried again", e)
            try threadPool.schedule(() => attempt(), TimeValue.timeValueMillis(retryPause.toMillis),
              threadPool.generic())
            catch case rejected: Exception => result.onFailure(rejected)
      ): (r, limit) =>
        r.heartbeat(heartbeat.term, heartbeat.absoluteTimeInMillis, limit).map[Void](_ => null)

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
