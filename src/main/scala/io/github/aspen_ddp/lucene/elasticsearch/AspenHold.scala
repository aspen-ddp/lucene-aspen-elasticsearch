package io.github.aspen_ddp.lucene.elasticsearch

/** Whether a search copy's engine is held (it must wake its primary before it completes a waiting search, as the
  * primary may be skipping refreshes on its consent), and its wake under way: one per `AspenSearchEngine`, forgotten
  * with it. The other side is the primary's `AspenHoldBack`.
  *
  * The invariant is that a copy whose consent the primary counts is held. A successful wake ends the hold, and the
  * primary drops the consent as it begins to serve it, so a consent must not come from an ask that a wake overtook. An
  * ask marks the copy held (`mark`), which is refused from a wake's start until its success is applied, and consents
  * only if no wake has begun since (`confirms`).
  *
  * Thread-safe; it never blocks beyond its own lock
  */
final class AspenHold:
  private val lock = new Object

  /** Guarded by `lock` */
  private var isHeld = false

  /** Whether a wake is under way, the pauses between its attempts included. Guarded by `lock` */
  private var waking = false

  /** How many wakes have begun: a mark's ticket. Guarded by `lock` */
  private var wakes = 0L

  /** Whether the copy is held; it stays so through a wake, until that succeeds */
  def held: Boolean = lock.synchronized { isHeld }

  /** Holds the copy, and answers the ticket to `confirms` it with; `None`, changing nothing, while a wake is under way:
    * its success would end this hold too
    */
  def mark(): Option[Long] = lock.synchronized {
    if waking then
      None
    else
      isHeld = true
      Some(wakes)
  }

  /** Whether the copy is still held by the mark that answered `ticket`: no wake has begun since */
  def confirms(ticket: Long): Boolean = lock.synchronized { isHeld && ticket == wakes }

  /** Begins a wake, which is the caller's to carry on until it succeeds (`endWake`); false if one is under way, or the
    * copy is not held
    */
  def beginWake(): Boolean = lock.synchronized {
    val begins = isHeld && !waking
    if begins then
      waking = true
      wakes += 1
    begins
  }

  /** The wake under way succeeded, or found a primary that never idles: the copy is no longer held. Any other failed
    * attempt does not end the wake
    */
  def endWake(): Unit = lock.synchronized {
    waking = false
    isHeld = false
  }
