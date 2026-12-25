package io.github.aspen_ddp.lucene.elasticsearch

import org.scalatest.funsuite.AnyFunSuite

/** Which copies of a separated index each kind of node takes. The decider on a cluster is `AspenPlacementSuite`'s */
class AspenCopiesDeciderSuite extends AnyFunSuite:
  EsLogging.ensure()

  test("an index node takes primaries, a search node replicas, and any other node both"):
    for (copies, primary, replica) <- Seq((None, true, true), (Some("all"), true, true), (Some("index"), true, false),
        (Some("search"), false, true)) do
      assert(AspenCopiesDecider.allowed(primary = true, copies) == primary, copies)
      assert(AspenCopiesDecider.allowed(primary = false, copies) == replica, copies)
