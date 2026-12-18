package io.github.aspen_ddp.lucene.elasticsearch

import org.scalatest.funsuite.AnyFunSuite

class AspenPluginSuite extends AnyFunSuite:
  test("the plugin constructs and its linkage check loads every bundled class"):
    new AspenPlugin
    assert(LinkageCheck.classes.map(_.getName).toSet == Set(
      "io.github.aspen_ddp.lucene.AspenDirectory", "io.github.aspen_ddp.lucene.AspenLog",
      "com.google.protobuf.Message", "io.netty.channel.Channel", "com.github.luben.zstd.Zstd"))
