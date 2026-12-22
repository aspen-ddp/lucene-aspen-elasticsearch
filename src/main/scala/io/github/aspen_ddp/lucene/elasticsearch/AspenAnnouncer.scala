package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.logging.log4j.LogManager

import java.util.concurrent.atomic.AtomicBoolean
import scala.util.control.NonFatal

/** Sends an engine's announcements of published points, one at a time, keeping only the newest while one is sent.
  *
  * `announce` is called from the engine's refresh thread and must never wait on the network, so it only records the
  * announcement and, when none is in flight, starts `send`. `send` starts sending asynchronously and calls its `done`
  * function once when the send ends, on success or failure, usually from a network thread. Announcements made while
  * one is in flight replace the one waiting, which is sent when the one in flight ends: a replica only needs the
  * newest point, so the older ones are dropped, and the sends never queue up behind a slow or unreachable replica.
  *
  * A `send` that throws counts as ended (logged at debug), so a failing send never stops later announcements. Calls to
  * `done` after the first for a send are ignored. `announce` throws only a fatal error (`NonFatal` false) from `send`,
  * which still ends the send first.
  *
  * @param send starts sending (primary term, version) and calls the function it is given when the send ends
  */
final class AspenAnnouncer(send: (Long, Long, () => Unit) => Unit):
  import AspenAnnouncer.log

  private val lock = new Object
  private var inFlight = false
  private var waiting: Option[(Long, Long)] = None

  /** Announces a published point: sent now if none is in flight, else it replaces the one waiting */
  def announce(primaryTerm: Long, version: Long): Unit =
    val idle = lock.synchronized {
      if inFlight then
        waiting = Some((primaryTerm, version))
        false
      else
        inFlight = true
        true
    }
    if idle then
      sendOne(primaryTerm, version)

  /** Sends one announcement, outside the lock; when it ends, sends the waiting one if any */
  private def sendOne(primaryTerm: Long, version: Long): Unit =
    val ended = new AtomicBoolean(false)
    def end(): Unit =
      if ended.compareAndSet(false, true) then
        val next = lock.synchronized {
          val n = waiting
          waiting = None
          if n.isEmpty then
            inFlight = false
          n
        }
        next.foreach((t, v) => sendOne(t, v))
    try
      send(primaryTerm, version, () => end())
    catch
      case NonFatal(e) =>
        log.debug(s"announcing ($primaryTerm, $version) failed: $e")
        end()
      case e: Throwable =>
        // Fatal (an OutOfMemoryError): the send still ends, so the announcer is not left in flight, then it propagates
        try end()
        finally throw e

object AspenAnnouncer:
  private val log = LogManager.getLogger(classOf[AspenAnnouncer])
