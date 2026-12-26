package io.github.aspen_ddp.lucene.elasticsearch

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** `AspenHold`: when a search copy is held, and which marks a wake overtakes */
class AspenHoldSuite extends AnyFunSuite with Matchers:

  test("mark holds, and is confirmed until a wake begins"):
    val hold = AspenHold()
    hold.held shouldBe false
    val ticket = hold.mark().get
    hold.held shouldBe true
    hold.confirms(ticket) shouldBe true
    // Marking again, as a second ask does, voids nothing
    val again = hold.mark().get
    hold.confirms(ticket) shouldBe true
    hold.confirms(again) shouldBe true
    hold.beginWake() shouldBe true
    hold.confirms(ticket) shouldBe false
    hold.confirms(again) shouldBe false

  test("no mark while a wake is under way"):
    val hold = AspenHold()
    hold.mark()
    hold.beginWake() shouldBe true
    hold.mark() shouldBe None
    hold.endWake()
    hold.mark() should not be empty

  test("a mark made before a wake that has ended is not confirmed"):
    val hold = AspenHold()
    val before = hold.mark().get
    hold.beginWake() shouldBe true
    hold.endWake()
    hold.confirms(before) shouldBe false
    // Held again, by a later mark: still not by the first
    val after = hold.mark().get
    hold.confirms(before) shouldBe false
    hold.confirms(after) shouldBe true

  test("one wake at a time"):
    val hold = AspenHold()
    hold.beginWake() shouldBe false
    hold.mark()
    hold.beginWake() shouldBe true
    hold.beginWake() shouldBe false
    hold.endWake()
    hold.beginWake() shouldBe false
    hold.mark()
    hold.beginWake() shouldBe true

  test("a wake that has not succeeded keeps it held"):
    val hold = AspenHold()
    hold.mark()
    hold.beginWake() shouldBe true
    hold.held shouldBe true
    hold.endWake()
    hold.held shouldBe false
