package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.logging.LogManager

import java.io.IOException
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise, TimeoutException, blocking}
import scala.util.{Failure, Success}

/** The node's connection to Aspen: one shared, memoized attempt to build the node's `AspenNode`, started at node
  * startup and never blocking it, so an Aspen system that is unreachable while the cluster starts keeps only Aspen
  * shards down, not the node. A failed attempt is logged and replaced by a new one on the next demand, but not sooner
  * than `retryFloor` after it failed. Crash-only: `close` only releases a connected node early
  *
  * @param connect    builds the node (blocking); runs on `ec`
  * @param retryFloor the least time between a failed attempt and the next
  * @param wait       how long `node()` waits for an attempt in progress, by default
  */
final class AspenNodeConnection(connect: () => AspenNode, retryFloor: FiniteDuration = 5.seconds,
                                wait: FiniteDuration = 30.seconds)(using ec: ExecutionContext):
  private final class Attempt(val result: Future[AspenNode]):
    /** When the attempt failed (System.nanoTime), once its failure is recorded */
    @volatile var failedAt: Option[Long] = None

  private val current = AtomicReference[Attempt](null)
  @volatile private var lastFailure: Option[Throwable] = None
  @volatile private var closed = false

  /** Starts the first attempt, without waiting for it */
  def start(): Unit = attempt()

  /** The node, waiting up to `wait` for an attempt in progress, and starting a new attempt if the last one failed at
    * least `retryFloor` ago. Fails `IOException` naming `aspen.client.config` and the last failure's cause if there is
    * no node yet
    */
  def node(): AspenNode = node(wait)

  /** As `node()`, waiting up to `within` for an attempt in progress, which goes on in the background if it is not done
    * by then (the cluster applier thread waits less than the default: see `AspenDirectoryFactory`)
    */
  def node(within: FiniteDuration): AspenNode =
    val f = attempt()
    try Await.ready(f, within)
    catch case _: TimeoutException => ()
    f.value match
      case Some(Success(n)) => n
      case Some(Failure(e)) => throw unreachable(Some(e), within)
      case None => throw unreachable(lastFailure, within)

  /** The node, once it is connected: the attempt in progress, or a new one as `node()` starts it, which may fail. Never
    * blocks
    */
  def connected(): Future[AspenNode] = attempt()

  /** Releases the node if it connected, now or later, best-effort; no new attempt starts afterwards */
  def close(): Unit =
    closed = true
    Option(current.get).foreach(_.result.foreach(_.close()))

  private def unreachable(cause: Option[Throwable], within: FiniteDuration): IOException =
    val why = cause.fold(s"no connection within $within")(e => s"last failure: $e")
    new IOException(s"this node cannot reach the Aspen system of aspen.client.config ($why)", cause.orNull)

  private def attempt(): Future[AspenNode] =
    val a = current.get
    val retry = !closed && (a == null || a.failedAt.exists(t => System.nanoTime - t >= retryFloor.toNanos))
    if closed && a == null then
      Future.failed(new IOException("the connection to the Aspen system is closed (the node is stopping)"))
    else if !retry then
      a.result
    else
      val p = Promise[AspenNode]()
      val next = Attempt(p.future)
      if current.compareAndSet(a, next) then
        p.completeWith(Future(blocking(connect())))
        p.future.onComplete:
          case Failure(e) =>
            AspenNodeConnection.log.warn(s"Cannot connect to the Aspen system of aspen.client.config; Aspen shards " +
              s"fail until it is reachable (next attempt on demand, at least $retryFloor from now)", e)
            lastFailure = Some(e)
            next.failedAt = Some(System.nanoTime)
          case Success(n) =>
            if closed then n.close()
        p.future
      else
        attempt()

object AspenNodeConnection:
  private val log = LogManager.getLogger(classOf[AspenNodeConnection])
