package io.github.aspen_ddp.lucene.elasticsearch

import org.scalatest.funsuite.AnyFunSuite

import scala.collection.mutable.ArrayBuffer

class AspenAnnouncerSuite extends AnyFunSuite:

  test("each announcement is sent when none is in flight") {
    val sent = ArrayBuffer.empty[(Long, Long)]
    val announcer = AspenAnnouncer((term, version, done) =>
      sent += ((term, version))
      done())
    announcer.announce(1, 1)
    announcer.announce(1, 2)
    announcer.announce(2, 3)
    assert(sent.toList == List((1L, 1L), (1L, 2L), (2L, 3L)))
  }

  test("announcements made while one is in flight coalesce into the newest") {
    val sent = ArrayBuffer.empty[(Long, Long, () => Unit)]
    val announcer = AspenAnnouncer((term, version, done) => sent += ((term, version, done)))
    announcer.announce(1, 1)
    announcer.announce(1, 2)
    announcer.announce(1, 3)
    announcer.announce(1, 4)
    assert(sent.map((t, v, _) => (t, v)).toList == List((1L, 1L)))
    sent(0)._3()
    assert(sent.map((t, v, _) => (t, v)).toList == List((1L, 1L), (1L, 4L)))
    sent(1)._3()
    assert(sent.size == 2)
  }

  test("a send that throws counts as ended") {
    val sent = ArrayBuffer.empty[(Long, Long)]
    var first = true
    val announcer = AspenAnnouncer((term, version, done) =>
      sent += ((term, version))
      if first then
        first = false
        throw RuntimeException("send failed"))
    announcer.announce(1, 1)
    announcer.announce(1, 2)
    assert(sent.toList == List((1L, 1L), (1L, 2L)))
  }

  test("a send that throws a fatal error ends the send and propagates the error") {
    val sent = ArrayBuffer.empty[(Long, Long)]
    var first = true
    val announcer = AspenAnnouncer((term, version, done) =>
      sent += ((term, version))
      if first then
        first = false
        throw OutOfMemoryError("send failed"))
    assertThrows[OutOfMemoryError](announcer.announce(1, 1))
    announcer.announce(1, 2)
    assert(sent.toList == List((1L, 1L), (1L, 2L)))
  }
