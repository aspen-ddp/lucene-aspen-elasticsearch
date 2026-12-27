package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.support.SubscribableListener
import org.elasticsearch.core.TimeValue
import org.elasticsearch.threadpool.ThreadPool

import java.io.IOException
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** Calls to a cluster's term record on behalf of Elasticsearch's coordination code, which calls with its mutex held and
  * answers through listeners.
  *
  * The caller's thread only starts a call. `record` and all Aspen work run on the plugin's executor. The listener
  * completes on Elasticsearch's generic pool, in the caller's thread context: the coordinator takes its mutex in it,
  * which may be held for as long as a cluster state write takes, and sends requests that must be in the system context.
  * Not on the coordination pool, whose one thread does those writes: a heartbeat must not wait for them
  *
  * @param record the term record, asked for at each call, so a failure is retried by the next one. The connection to
  *               Aspen behind it may take any time: a call's limit covers it
  */
private[elasticsearch] final class AspenTermCalls(record: () => Future[AspenTermRecord], val threadPool: ThreadPool)
                                                 (using ExecutionContext):

  /** Runs `call` on the term record, with the time it has left, and completes `listener` exactly once: with its result,
    * its failure (always an `Exception`), or a timeout after `limit`, at once if that is not positive. A record that
    * comes only after that is not used
    */
  def apply[T](limit: FiniteDuration, listener: ActionListener[T])
              (call: (AspenTermRecord, FiniteDuration) => Future[T]): Unit =
    val result = new SubscribableListener[T]
    result.addListener(listener, threadPool.generic(), threadPool.getThreadContext)
    if limit <= Duration.Zero then
      result.onFailure(new IOException("no time left for a call to the term record"))
    else
      start(limit, result)(call)

  private def start[T](limit: FiniteDuration, result: SubscribableListener[T])
                      (call: (AspenTermRecord, FiniteDuration) => Future[T]): Unit =
    result.addTimeout(TimeValue.timeValueMillis(limit.toMillis), threadPool, threadPool.generic())
    val deadline = limit.fromNow
    Future.unit.flatMap(_ => record()).flatMap: r =>
      val left = deadline.timeLeft
      if result.isDone || left <= Duration.Zero then
        Future.failed(new IOException(s"no connection to the term record within $limit"))
      else
        call(r, left)
    .onComplete:
      case Success(value) => result.onResponse(value)
      case Failure(e) => result.onFailure(AspenTermCalls.asException(e))

private[elasticsearch] object AspenTermCalls:
  /** What a listener is given for `e`: Elasticsearch ends the process on an Error */
  def asException(e: Throwable): Exception = e match
    case e: Exception => e
    case _ => new IOException(s"a call to the term record failed: $e", e)
