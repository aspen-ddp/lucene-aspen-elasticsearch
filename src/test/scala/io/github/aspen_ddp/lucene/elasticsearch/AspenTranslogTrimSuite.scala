package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, LogOptions}
import org.elasticsearch.index.translog.TranslogDeletionPolicy

import scala.concurrent.duration.*

class AspenTranslogTrimSuite extends AspenTranslogSuiteBase:
  override def holder: String = "translog-trim"

  /** Adds operations 0..9, syncs with the global checkpoint at 9 and moves the safe commit to 9, as a flush does */
  private def addAndCommit(fixture: TranslogFixture, translog: AspenTranslog): Unit =
    (0 until 10).foreach(i => translog.add(op(s"doc-$i", i)))
    fixture.globalCheckpoint.set(9)
    translog.sync()
    fixture.deletionPolicy.setLocalCheckpointOfSafeCommit(9)

  atest("a trim frees the operations at or below the safe commit's local checkpoint"):
    onTranslog(): (fixture, translog) =>
      addAndCommit(fixture, translog)
      translog.trimUnreferencedReaders()
      loggedSeqNos(fixture.dir) shouldBe empty
      fixture.provider.readGlobalCheckpoint(fixture.shard.context, translog.getTranslogUUID) shouldBe 9
      val stats = translog.stats()
      stats.estimatedNumberOfOperations shouldBe 0
      stats.getTranslogSizeInBytes shouldBe 0

  atest("an open snapshot holds the log"):
    onTranslog(): (fixture, translog) =>
      (0 until 10).foreach(i => translog.add(op(s"doc-$i", i)))
      val snapshot = translog.newSnapshot(0, 9)
      fixture.globalCheckpoint.set(9)
      translog.sync()
      fixture.deletionPolicy.setLocalCheckpointOfSafeCommit(9)
      translog.trimUnreferencedReaders()
      drain(snapshot).map(_.seqNo) shouldBe (0L to 9L)
      translog.trimUnreferencedReaders()
      loggedSeqNos(fixture.dir) shouldBe empty

  atest("a trim marker that still applies survives the trim"):
    onTranslog(): (fixture, translog) =>
      (0 to 5).foreach(i => translog.add(op(s"doc-$i", i, 1)))
      fixture.primaryTerm.set(2)
      translog.trimOperations(2, 2)
      (3 to 8).foreach(i => translog.add(op(s"doc-$i-2", i, 2)))
      translog.sync()
      fixture.deletionPolicy.setLocalCheckpointOfSafeCommit(0)
      translog.trimUnreferencedReaders()
      loggedSeqNos(fixture.dir).head shouldBe 1
      assert(records(fixture.dir).exists(_._2.isInstanceOf[TrimRecord]), "the marker was trimmed")
      val ops = drain(translog.newSnapshot(0, 8))
      ops.map(o => (o.seqNo, o.primaryTerm)) shouldBe Vector((1L, 1L), (2L, 1L)) ++ (3L to 8L).map((_, 2L))

  atest("a trim with nothing new to free writes nothing"):
    onTranslog(): (fixture, translog) =>
      addAndCommit(fixture, translog)
      translog.trimUnreferencedReaders()
      val before = records(fixture.dir)
      translog.trimUnreferencedReaders()
      translog.trimUnreferencedReaders()
      records(fixture.dir) shouldBe before

  atest("a trim past the last durable global checkpoint waits for the sync in flight"):
    // A batch lingers a second before it commits, so a sync started just before the trim is still in flight
    onTranslog(AspenTranslogProvider(LogOptions(linger = 1.second))): (fixture, translog) =>
      (0 to 4).foreach(i => translog.add(op(s"doc-$i", i)))
      translog.sync()
      fixture.deletionPolicy.setLocalCheckpointOfSafeCommit(4)
      fixture.globalCheckpoint.set(4)
      val syncer = new Thread(() => translog.sync())
      syncer.start()
      Thread.sleep(300)
      translog.trimUnreferencedReaders()
      // Once the trim returns, the log must still hold a durable global-checkpoint record
      fixture.provider.readGlobalCheckpoint(fixture.shard.context, translog.getTranslogUUID) shouldBe 4
      syncer.join(30000)
      loggedSeqNos(fixture.dir) shouldBe empty

  atest("a closed shard's stats and trim go through the provider, under write.lock as NoOpEngine holds it"):
    onTranslog(): (fixture, translog) =>
      (0 until 10).foreach(i => translog.add(op(s"doc-$i", i)))
      fixture.globalCheckpoint.set(9)
      translog.sync()
      val uuid = translog.getTranslogUUID
      translog.close()
      loggedSeqNos(fixture.dir) shouldBe (0L to 9L)
      // The closed shard's engine reads the last commit's local checkpoint into a new policy
      val policy = new TranslogDeletionPolicy()
      policy.setLocalCheckpointOfSafeCommit(9)
      val before = fixture.provider.readTranslogStats(fixture.config, uuid, policy)
      before.estimatedNumberOfOperations shouldBe 10
      before.getUncommittedOperations shouldBe 0
      val after = fixture.provider.trimUnreferencedTranslog(fixture.config, uuid, policy)
      loggedSeqNos(fixture.dir) shouldBe empty
      after.estimatedNumberOfOperations shouldBe 0
      after.getTranslogSizeInBytes shouldBe 0
      fixture.provider.readGlobalCheckpoint(fixture.shard.context, uuid) shouldBe 9
      // The shard opens again on the trimmed log
      val reopened = fixture.open()
      try
        reopened.getLastSyncedGlobalCheckpoint shouldBe 9
        reopened.stats().estimatedNumberOfOperations shouldBe 0
      finally reopened.close()

  atest("a closed shard's trim at a primary term above the directory's lock token writes nothing"):
    // The directory's token is the term its write.lock was taken at (the factory sets it to the shard's term); a trim
    // for a higher term would write under a fence a writer at that lower term may still hold
    onTranslog(): (fixture, translog) =>
      (0 until 10).foreach(i => translog.add(op(s"doc-$i", i)))
      fixture.globalCheckpoint.set(9)
      translog.sync()
      val uuid = translog.getTranslogUUID
      translog.close()
      val policy = new TranslogDeletionPolicy()
      policy.setLocalCheckpointOfSafeCommit(9)
      val before = records(fixture.dir)
      fixture.primaryTerm.set(fixture.dir.lockToken + 1)
      val e = intercept[IllegalStateException](fixture.provider.trimUnreferencedTranslog(fixture.config, uuid, policy))
      e.getMessage should include("lock token")
      records(fixture.dir) shouldBe before

  atest("readOperation of a trimmed location is null, for a realtime get to fall back to Lucene"):
    onTranslog(AspenTranslogProvider(readWindowBytes = 0)): (fixture, translog) =>
      val location = translog.add(op("doc-0", 0))
      translog.readOperation(location, -1).seqNo shouldBe 0
      (1 until 10).foreach(i => translog.add(op(s"doc-$i", i)))
      fixture.globalCheckpoint.set(9)
      translog.sync()
      fixture.deletionPolicy.setLocalCheckpointOfSafeCommit(9)
      translog.trimUnreferencedReaders()
      loggedSeqNos(fixture.dir) shouldBe empty
      translog.readOperation(location, -1) shouldBe null
