package io.github.aspen_ddp.lucene.elasticsearch

import org.scalatest.funsuite.AnyFunSuite

class AspenPluginSuite extends AnyFunSuite:
  test("the plugin constructs and its linkage check loads every bundled class"):
    new AspenPlugin
    assert(LinkageCheck.classes.map(_.getName).toSet == Set(
      "io.github.aspen_ddp.lucene.AspenDirectory", "io.github.aspen_ddp.lucene.AspenLog",
      "com.google.protobuf.Message", "io.netty.channel.Channel", "com.github.luben.zstd.Zstd"))

  test("the entitlement policy grants only what the plugin's libraries need"):
    // Each grant needs an observed or documented need (CLAUDE.md): files under the data path come with the mirrors
    // and the block cache's disk tier, in later stages
    val policy = scala.io.Source.fromResource("entitlement-policy.yaml").getLines().toSeq
    val granted = policy.collect { case s"  - $name" => name.stripSuffix(":") }
    assert(policy.contains("ALL-UNNAMED:"))
    assert(granted.toSet == Set("outbound_network", "manage_threads", "load_native_libraries"))
