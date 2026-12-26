package io.github.aspen_ddp.lucene.elasticsearch

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.*

/** `AspenHoldBack`: whom it asks, which answers it counts, and when every copy is held */
class AspenHoldBackSuite extends AnyFunSuite with Matchers:

  /** A hold-back on a clock the test moves, whose asks are recorded with their callbacks */
  private final class Asking:
    /** Starts near the clock's overflow, which `System.nanoTime` may cross */
    var now: Long = Long.MaxValue - 5.seconds.toNanos
    val asks = ArrayBuffer.empty[(String, HoldBackAnswer => Unit)]
    val holdBack = AspenHoldBack((copy, answer) => asks += ((copy, answer)), () => now)

    /** The copies asked so far, in order */
    def asked: Seq[String] = asks.map(_._1).toSeq

    /** Answers the newest ask to `copy` */
    def answer(copy: String, answer: HoldBackAnswer): Unit = asks.filter(_._1 == copy).last._2(answer)

  test("no copies: all held, nobody asked"):
    val a = Asking()
    a.holdBack.allHeld(Set.empty) shouldBe true
    a.asked shouldBe empty

  test("each copy is asked once, and all are held once every one consents"):
    val a = Asking()
    a.holdBack.allHeld(Set("a", "b")) shouldBe false
    a.holdBack.allHeld(Set("a", "b")) shouldBe false
    a.asked should contain theSameElementsAs Seq("a", "b")
    a.answer("a", HoldBackAnswer.Consent)
    a.holdBack.allHeld(Set("a", "b")) shouldBe false
    a.answer("b", HoldBackAnswer.Consent)
    a.holdBack.allHeld(Set("a", "b")) shouldBe true
    a.holdBack.allHeld(Set("a", "b")) shouldBe true
    a.asked should have size 2

  test("a refusal is not asked again before its delay"):
    val a = Asking()
    val start = a.now
    a.holdBack.allHeld(Set("a")) shouldBe false
    a.answer("a", HoldBackAnswer.Refuse(10.seconds))
    a.now = start + 9.seconds.toNanos
    a.holdBack.allHeld(Set("a")) shouldBe false
    a.asked should have size 1
    a.now = start + 10.seconds.toNanos
    a.holdBack.allHeld(Set("a")) shouldBe false
    a.asked should have size 2

  test("a failed ask is asked again at the next call"):
    val a = Asking()
    a.holdBack.allHeld(Set("a")) shouldBe false
    a.answer("a", HoldBackAnswer.Refuse(Duration.Zero))
    a.asked should have size 1
    a.holdBack.allHeld(Set("a")) shouldBe false
    a.asked should have size 2

  test("an ask that throws counts as a failed one"):
    var asks = 0
    val holdBack = AspenHoldBack: (_, _) =>
      asks += 1
      throw new RuntimeException("ask failed")
    holdBack.allHeld(Set("a", "b")) shouldBe false
    asks shouldBe 2
    holdBack.allHeld(Set("a", "b")) shouldBe false
    asks shouldBe 4

  test("an ask that throws a fatal error propagates it, and every copy can be asked again"):
    val asked = ArrayBuffer.empty[String]
    val holdBack = AspenHoldBack: (copy, _) =>
      asked += copy
      if asked.size == 1 then throw new OutOfMemoryError("ask failed")
    intercept[OutOfMemoryError](holdBack.allHeld(Set("a", "b")))
    asked should have size 1
    holdBack.allHeld(Set("a", "b")) shouldBe false
    asked.drop(1) should contain theSameElementsAs Seq("a", "b")

  test("a wake drops the consent"):
    val a = Asking()
    a.holdBack.allHeld(Set("a"))
    a.answer("a", HoldBackAnswer.Consent)
    a.holdBack.allHeld(Set("a")) shouldBe true
    a.holdBack.woken("a")
    a.holdBack.allHeld(Set("a")) shouldBe false
    a.asked should have size 2

  test("a consent to an ask overtaken by a wake is ignored"):
    val a = Asking()
    a.holdBack.allHeld(Set("a"))
    a.holdBack.woken("a")
    a.asks(0)._2(HoldBackAnswer.Consent)
    a.holdBack.allHeld(Set("a")) shouldBe false
    a.asked should have size 2
    // Nor does it count for the new ask in flight
    a.asks(0)._2(HoldBackAnswer.Consent)
    a.holdBack.allHeld(Set("a")) shouldBe false
    a.asked should have size 2
    a.asks(1)._2(HoldBackAnswer.Consent)
    a.holdBack.allHeld(Set("a")) shouldBe true

  test("a new copy is asked; a copy gone and back is asked again"):
    val a = Asking()
    a.holdBack.allHeld(Set("a"))
    a.answer("a", HoldBackAnswer.Consent)
    a.holdBack.allHeld(Set("a", "b")) shouldBe false
    a.asked shouldBe Seq("a", "b")
    a.answer("b", HoldBackAnswer.Consent)
    a.holdBack.allHeld(Set("a", "b")) shouldBe true
    a.holdBack.allHeld(Set("b")) shouldBe true
    a.holdBack.allHeld(Set("a", "b")) shouldBe false
    a.asked shouldBe Seq("a", "b", "a")

  test("an ask answered twice counts its first answer"):
    val a = Asking()
    a.holdBack.allHeld(Set("a", "b"))
    a.answer("a", HoldBackAnswer.Consent)
    a.answer("a", HoldBackAnswer.Refuse(10.seconds))
    a.answer("b", HoldBackAnswer.Refuse(10.seconds))
    a.answer("b", HoldBackAnswer.Consent)
    a.holdBack.allHeld(Set("a", "b")) shouldBe false
    a.asked should have size 2
    a.holdBack.allHeld(Set("a")) shouldBe true
