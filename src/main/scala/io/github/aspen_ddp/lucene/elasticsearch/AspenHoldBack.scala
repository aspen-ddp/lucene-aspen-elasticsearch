package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.logging.log4j.LogManager

import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.control.NonFatal

/** A search copy's answer to its primary's ask to be held back */
enum HoldBackAnswer:
  /** The copy is held: it shows nothing newer to a search until it has woken its primary */
  case Consent

  /** The copy is not held, as far as the primary may rely on. It is asked again no sooner than `askAgainIn` from now;
    * a failed ask is `Refuse(Duration.Zero)`, asked again at the next scheduled refresh
    */
  case Refuse(askAgainIn: FiniteDuration)

/** Which of a shard's search copies have consented to being held back, so that their primary may skip scheduled
  * refreshes while nobody searches: one per primary engine, forgotten with it, so a new primary counts no consent.
  *
  * The invariant is that a copy whose consent is counted is held; when in doubt a copy is not counted, which costs only
  * refreshes. So each ask has its own id, and its answer counts only while the copy is still being asked under that id:
  * an answer that comes after the copy woke the primary (`woken`) or left the shard, or a second one, is ignored.
  *
  * Thread-safe. It never blocks: `ask` runs outside the lock, on the thread calling `allHeld` (a scheduled refresh).
  *
  * @param ask starts asking a copy (by allocation id) to be held back, without waiting, and calls the function it is
  *   given with the copy's answer, from any thread. It must always answer in the end (a timeout is a failed ask), as a
  *   copy is not asked again while an ask to it is in flight. If it throws, the ask failed (logged at debug); a fatal
  *   error (`NonFatal` false) also propagates
  * @param nanoTime the clock refusals' delays are measured on (tests move their own)
  */
final class AspenHoldBack(ask: (String, HoldBackAnswer => Unit) => Unit, nanoTime: () => Long = () => System.nanoTime):
  import AspenHoldBack.{CopyState, log}

  private val lock = new Object

  /** What is known of each copy; one without an entry is to be asked. Guarded by `lock` */
  private var states = Map.empty[String, CopyState]

  /** The last ask's id. Guarded by `lock` */
  private var lastAsk = 0L

  /** Whether every one of `copies` (the allocation ids of the shard's assigned search copies) has a counted consent.
    * If not, starts asking each copy without one, unless an ask to it is in flight or it refused until later; their
    * answers count from the next call on. Forgets every other copy
    */
  def allHeld(copies: Set[String]): Boolean =
    val held = lock.synchronized {
      states = states.filter((copy, _) => copies.contains(copy))
      copies.forall(copy => states.get(copy).contains(CopyState.Held))
    }
    if !held then copies.foreach(askIfDue)
    held

  /** Notes that `copy` has woken the primary, so is held no longer: drops its consent, and voids an ask to it in
    * flight, whose consent may have been given before the wake
    */
  def woken(copy: String): Unit = lock.synchronized { states -= copy }

  /** Asks `copy`, unless it is held, being asked, or refused until later */
  private def askIfDue(copy: String): Unit =
    val started = lock.synchronized {
      val due = states.get(copy) match
        case None => true
        case Some(CopyState.Refused(until)) => nanoTime() - until >= 0
        case Some(_) => false
      if due then
        lastAsk += 1
        states += copy -> CopyState.Asking(lastAsk)
        Some(lastAsk)
      else
        None
    }
    started.foreach: id =>
      try ask(copy, answered(copy, id, _))
      catch
        case e: Throwable =>
          answered(copy, id, HoldBackAnswer.Refuse(Duration.Zero))
          if NonFatal(e) then log.debug(s"asking search copy $copy to be held back failed", e)
          else throw e

  /** Records `copy`'s answer to the ask `id`, unless that ask was answered already or voided */
  private def answered(copy: String, id: Long, answer: HoldBackAnswer): Unit = lock.synchronized {
    if states.get(copy).contains(CopyState.Asking(id)) then
      states += copy -> (answer match
        case HoldBackAnswer.Consent => CopyState.Held
        case HoldBackAnswer.Refuse(askAgainIn) => CopyState.Refused(nanoTime() + askAgainIn.toNanos))
  }

object AspenHoldBack:
  private val log = LogManager.getLogger(classOf[AspenHoldBack])

  /** What a primary knows of a search copy */
  private enum CopyState:
    /** Its consent is counted */
    case Held

    /** The ask `id` is in flight */
    case Asking(id: Long)

    /** It refused, and is not asked again before `until`, on the `nanoTime` clock */
    case Refused(until: Long)
