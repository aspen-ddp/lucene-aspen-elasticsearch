package io.github.aspen_ddp.lucene.elasticsearch

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** `TransportAspenPrimaryRelocationAction.timed`, which times each phase of a relocation on its source */
class RelocationTimingsSuite extends AnyFunSuite with Matchers:
  // The action's companion logs through Elasticsearch's logging
  EsLogging.ensure()

  import TransportAspenPrimaryRelocationAction.timed

  test("a phase that succeeds records its duration and returns its result"):
    var recorded = -1L
    timed(recorded = _)(42) shouldBe 42
    recorded should be >= 0L

  test("a phase that fails still records how long it ran, and its failure passes through"):
    var recorded = -1L
    val e = intercept[IllegalStateException]:
      timed(recorded = _):
        Thread.sleep(20)
        throw new IllegalStateException("phase failed")
    e.getMessage shouldBe "phase failed"
    recorded should be >= 20_000_000L
