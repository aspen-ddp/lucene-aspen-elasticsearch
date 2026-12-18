package io.github.aspen_ddp.lucene.elasticsearch

class AspenTranslogSnapshotSuite extends AspenTranslogSuiteBase:
  override def holder: String = "translog-snapshot"

  atest("a snapshot yields the operations in range"):
    onTranslog(): (_, translog) =>
      (0 until 10).foreach(i => translog.add(op(s"doc-$i", i)))
      val snapshot = translog.newSnapshot(5, 7)
      snapshot.totalOperations shouldBe 3
      drain(snapshot).map(_.seqNo) shouldBe Vector(5L, 6L, 7L)

  atest("a reopened translog's snapshot replays every retained operation"):
    onTranslog(): (fixture, translog) =>
      (0 until 5).foreach(i => translog.add(op(s"doc-$i", i)))
      translog.sync()
      translog.close()
      val reopened = fixture.open()
      try drain(reopened.newSnapshot(0, Long.MaxValue)).map(_.seqNo) shouldBe (0L until 5L)
      finally reopened.close()

  atest("duplicates resolve to the highest term, then the later operation"):
    onTranslog(): (fixture, translog) =>
      fixture.primaryTerm.set(2)
      translog.add(op("first", 3, 1))
      translog.add(op("second", 3, 2))
      translog.add(op("third", 3, 2))
      val snapshot = translog.newSnapshot(0, Long.MaxValue)
      snapshot.totalOperations shouldBe 1
      drain(snapshot).map(idOf) shouldBe Vector("third")

  atest("a trim marker drops older-term operations above the seqNo, only before it"):
    onTranslog(): (fixture, translog) =>
      (0 until 6).foreach(i => translog.add(op(s"doc-$i", i, 1)))
      fixture.primaryTerm.set(2)
      translog.trimOperations(2, 2)
      translog.add(op("doc-6", 6, 1))
      drain(translog.newSnapshot(0, Long.MaxValue)).map(_.seqNo) shouldBe Vector(0L, 1L, 2L, 6L)

  atest("trim markers survive a reopen"):
    onTranslog(): (fixture, translog) =>
      (0 until 6).foreach(i => translog.add(op(s"doc-$i", i, 1)))
      fixture.primaryTerm.set(2)
      translog.trimOperations(2, 2)
      translog.add(op("doc-6", 6, 1))
      translog.sync()
      translog.close()
      val reopened = fixture.open()
      try drain(reopened.newSnapshot(0, Long.MaxValue)).map(_.seqNo) shouldBe Vector(0L, 1L, 2L, 6L)
      finally reopened.close()

  atest("trimming fails for a term above the current one"):
    onTranslog(): (_, translog) =>
      intercept[IllegalArgumentException](translog.trimOperations(2, 0))
      translog.getTragicException shouldBe null
      translog.isOpen shouldBe true

  atest("an open snapshot registers its first position until it is closed"):
    onTranslog(): (_, translog) =>
      val first = translog.add(op("doc-0", 0))
      translog.add(op("doc-1", 1))
      translog.oldestSnapshotPosition shouldBe None
      val snapshot = translog.newSnapshot(0, Long.MaxValue)
      translog.oldestSnapshotPosition shouldBe Some(TranslogRecords.position(first))
      snapshot.next().seqNo shouldBe 0
      snapshot.close()
      translog.oldestSnapshotPosition shouldBe None
