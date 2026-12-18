package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexConfig, NoSuchIndex}
import org.apache.lucene.store.{Directory, FilterDirectory, IOContext}
import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.cluster.routing.{RecoveryPriority, RecoverySource, ShardRouting, UnassignedInfo}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.IOUtils
import org.elasticsearch.index.{IndexSettings, IndexVersion}
import org.elasticsearch.index.shard.{ShardId, ShardPath}
import org.elasticsearch.index.store.ByteSizeDirectory

import java.io.IOException
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.util.Try
import scala.concurrent.{Await, ExecutionContext, Future, Promise, blocking}

class AspenDirectoryFactorySuite extends AspenElasticsearchSuite:
  private def aspenNode: AspenNode =
    new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096),
      AspenNode.directoryOptions("node-a"))(using executionContext)

  /** Index settings of a one-shard Aspen index whose shard 0 has primary term `term` */
  private def indexSettings(term: Long = 1, uuid: String = UUID.randomUUID().toString): IndexSettings =
    val md = IndexMetadata.builder("aspen-index")
      .settings(Settings.builder()
        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
        .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
        .put(AspenStoreSettings.Enabled.getKey, true))
      .primaryTerm(0, term)
      .build()
    // IndexSettings' plain constructor: Elasticsearch's IndexSettingsModule needs Lucene's test framework
    new IndexSettings(md, Settings.EMPTY)

  /** Opens shard 0 of `settings`' index through `factory`, as a primary (or a replica) */
  private def open(factory: AspenDirectoryFactory, settings: IndexSettings, primary: Boolean = true): Directory =
    val shardId = new ShardId(settings.getIndex, 0)
    val root = Files.createTempDirectory("aspen-shard-path")
    try
      val path = Files.createDirectories(root.resolve(settings.getUUID).resolve("0"))
      val routing = ShardRouting.newUnassigned(shardId, primary,
        if primary then RecoverySource.EmptyStoreRecoverySource.INSTANCE else RecoverySource.PeerRecoverySource.INSTANCE,
        new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"), ShardRouting.Role.DEFAULT,
        RecoveryPriority.UNASSIGNED_EXPECTED)
        .initialize("node-a", null, ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)
      factory.newDirectory(settings, new ShardPath(false, path, path, shardId), routing)
    finally IOUtils.rm(root)

  /** The `AspenDirectory` under `d`, waiting for a pending open */
  private def aspenOf(d: Directory): AspenDirectory =
    FilterDirectory.unwrap(d) match
      case p: AspenPendingDirectory => FilterDirectory.unwrap(p.directory).asInstanceOf[AspenDirectory]
      case other => other.asInstanceOf[AspenDirectory]

  test("a shard's Aspen index is named elasticsearch/<index UUID>/<shard>"):
    assert(AspenDirectoryFactory.indexName("u1", 3) == "elasticsearch/u1/3")

  /** A factory over `n`, with the test's open */
  private def factory(n: AspenNode,
                      openDirectory: AspenDirectoryFactory.Opener =
                        AspenDirectoryFactory.openOrCreate): AspenDirectoryFactory =
    AspenDirectoryFactory(_ => Some(n), () => true, 5.seconds, openDirectory)

  /** Runs `body` and returns how long it took */
  private def timed[T](body: => T): (T, FiniteDuration) =
    val start = System.nanoTime()
    val r = body
    (r, (System.nanoTime() - start).nanos)

  /** A directory whose close completes `closed` */
  private def closeObserved(closed: Promise[Unit]): Directory =
    new FilterDirectory(new org.apache.lucene.store.ByteBuffersDirectory()):
      override def close(): Unit =
        closed.trySuccess(())
        super.close()

  atest("a primary's directory is created in Aspen under its name, at the shard's primary term, as a ByteSizeDirectory"):
    val n = aspenNode
    blockingly:
      val settings = indexSettings(term = 7)
      val dir = open(factory(n), settings)
      try
        dir shouldBe a[ByteSizeDirectory]
        val out = dir.createOutput("f", IOContext.DEFAULT)
        out.writeBytes(Array.fill[Byte](100)(1), 100)
        out.close()
        aspenOf(dir).lockToken shouldBe 7
        dir.asInstanceOf[ByteSizeDirectory].estimateSizeInBytes() shouldBe 0
        dir.asInstanceOf[ByteSizeDirectory].estimateDataSetSizeInBytes() shouldBe 100
      finally dir.close()
      AspenIndex.open(client, AspenDirectoryFactory.indexName(settings.getUUID, 0), n.options)(using executionContext)
    .flatMap(identity)
    .map(_ => succeed)

  atest("opening a shard again reopens its Aspen index, with what was written"):
    val n = aspenNode
    blockingly:
      val settings = indexSettings()
      val first = open(factory(n), settings)
      val out = first.createOutput("kept", IOContext.DEFAULT)
      out.writeInt(42)
      out.close()
      first.close()
      val second = open(factory(n), indexSettings(term = 2, uuid = settings.getUUID))
      try second.listAll() should contain("kept")
      finally second.close()

  atest("a replica's directory never creates its Aspen index"):
    val n = aspenNode
    blockingly:
      val settings = indexSettings()
      val dir = open(factory(n), settings, primary = false)
      try intercept[IOException](dir.listAll())
      finally dir.close()
      settings
    .flatMap: settings =>
      AspenIndex.open(client, AspenDirectoryFactory.indexName(settings.getUUID, 0), n.options)(using executionContext)
        .transform(t => scala.util.Success(t))(using executionContext)
    .map: t =>
      t.failed.get shouldBe a[NoSuchIndex]

  atest("a replica's directory sets no lock token"):
    val n = aspenNode
    blockingly:
      val settings = indexSettings(term = 7)
      val primary = open(factory(n), settings)
      try primary.listAll()
      finally primary.close()
      val dir = open(factory(n), settings, primary = false)
      try
        dir shouldBe a[ByteSizeDirectory]
        aspenOf(dir).lockToken shouldBe 0
      finally dir.close()

  atest("a replica's directory refuses every write, so an IndexWriter over it fails and leaves the index unchanged"):
    import org.apache.lucene.document.{Document, Field, StringField}
    import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig}
    val n = aspenNode
    def doc(id: String): Document =
      val d = new Document()
      d.add(new StringField("id", id, Field.Store.NO))
      d
    blockingly:
      val settings = indexSettings(term = 3)
      val primary = open(factory(n), settings)
      try
        val w = new IndexWriter(primary, new IndexWriterConfig())
        try
          w.addDocument(doc("a"))
          w.commit()
        finally w.close()
        val before = primary.listAll().toSeq
        val dir = open(factory(n), settings, primary = false)
        try
          dir.listAll().toSeq shouldBe before
          val writing = intercept[IOException]:
            val w = new IndexWriter(dir, new IndexWriterConfig().setOpenMode(IndexWriterConfig.OpenMode.APPEND))
            try
              w.addDocument(doc("b"))
              w.commit()
            finally Try(w.rollback())
          writing.getMessage should include("search replica")
          intercept[IOException](dir.createOutput("x", IOContext.DEFAULT)).getMessage should include("search replica")
          intercept[IOException](dir.createTempOutput("x", "tmp", IOContext.DEFAULT))
          intercept[IOException](dir.rename(before.head, "renamed"))
          intercept[IOException](dir.deleteFile(before.head))
          aspenOf(dir).lockToken shouldBe 0
        finally dir.close()
        primary.listAll().toSeq shouldBe before
        val reader = DirectoryReader.open(primary)
        try reader.numDocs shouldBe 1
        finally reader.close()
      finally primary.close()

  atest("a node without aspen.client.config fails the shard, naming the setting"):
    blockingly:
      val f = AspenDirectoryFactory(_ => None, () => false, 5.seconds)
      val e = intercept[IllegalStateException](open(f, indexSettings()))
      e.getMessage should include("aspen.client.config")

  atest("newDirectory returns at once while the open is held, and the first use waits for it"):
    val n = aspenNode
    val held = Promise[Unit]()
    blockingly:
      val f = factory(n, (node, name, o, mayCreate) =>
        held.future.flatMap(_ => AspenDirectoryFactory.openOrCreate(node, name, o, mayCreate))(using executionContext))
      val (dir, took) = timed(open(f, indexSettings()))
      try
        took should be < 1.second
        val listing = Future(blocking(dir.listAll()))(using ExecutionContext.global)
        Thread.sleep(500)
        listing.isCompleted shouldBe false
        held.success(())
        Await.result(listing, 30.seconds) shouldBe empty
      finally dir.close()

  atest("newDirectory never waits for the node's connection"):
    val n = aspenNode
    val connected = new CountDownLatch(1)
    val asked = AtomicReference[(FiniteDuration, String)]()
    blockingly:
      val f = AspenDirectoryFactory(d =>
        asked.set((d, Thread.currentThread.getName))
        connected.await()
        Some(n), () => true, 7.seconds)
      val (dir, took) = timed(open(f, indexSettings()))
      try
        took should be < 1.second
        connected.countDown()
        dir.listAll() shouldBe empty
        asked.get._1 shouldBe 7.seconds
        asked.get._2 should startWith("aspen-directory-open")
      finally dir.close()

  atest("a failed open fails the first use with an IOException naming the index"):
    val n = aspenNode
    blockingly:
      val settings = indexSettings()
      val dir = open(factory(n, (_, _, _, _) => Future.failed(new RuntimeException("boom"))), settings)
      try
        val e = intercept[IOException](dir.listAll())
        e.getMessage should include(AspenDirectoryFactory.indexName(settings.getUUID, 0))
        e.getCause.getMessage shouldBe "boom"
      finally dir.close()

  atest("a shard closed while its open is pending closes the directory when it opens"):
    val n = aspenNode
    val late = Promise[Directory]()
    val closed = Promise[Unit]()
    blockingly:
      val dir = open(factory(n, (_, _, _, _) => late.future), indexSettings())
      dir.close()
      late.success(closeObserved(closed))
    .flatMap(_ => closed.future)
    .map(_ => succeed)

  atest("a pending directory closed before its index exists never creates it"):
    val n = aspenNode
    val connected = new CountDownLatch(1)
    blockingly:
      val settings = indexSettings()
      val f = AspenDirectoryFactory(_ =>
        connected.await()
        Some(n), () => true, 5.seconds)
      val dir = open(f, settings)
      dir.close()
      connected.countDown()
      val e = intercept[IOException](FilterDirectory.unwrap(dir).asInstanceOf[AspenPendingDirectory].directory)
      e.getMessage + Option(e.getCause).map(_.getMessage).getOrElse("") should include("closed before")
      settings
    .flatMap: settings =>
      AspenIndex.open(client, AspenDirectoryFactory.indexName(settings.getUUID, 0), n.options)(using executionContext)
        .transform(t => scala.util.Success(t))(using executionContext)
    .map: t =>
      t.failed.get shouldBe a[NoSuchIndex]

  atest("an abandoned pending directory fails its waiters at once and never creates its index"):
    val n = aspenNode
    val connected = new CountDownLatch(1)
    blockingly:
      val settings = indexSettings()
      val f = AspenDirectoryFactory(_ =>
        connected.await()
        Some(n), () => true, 5.seconds)
      val dir = open(f, settings)
      val pending = FilterDirectory.unwrap(dir).asInstanceOf[AspenPendingDirectory]
      val listing = Future(blocking(Try(dir.listAll())))(using ExecutionContext.global)
      Thread.sleep(200)
      pending.abandon()
      Await.result(listing, 5.seconds).failed.get shouldBe an[IOException]
      connected.countDown()
      Thread.sleep(1000)
      dir.close()
      settings
    .flatMap: settings =>
      AspenIndex.open(client, AspenDirectoryFactory.indexName(settings.getUUID, 0), n.options)(using executionContext)
        .transform(t => scala.util.Success(t))(using executionContext)
    .map: t =>
      t.failed.get shouldBe a[NoSuchIndex]

  atest("a thread interrupted while waiting for the open gets an IOException and keeps its interrupt"):
    val n = aspenNode
    val late = Promise[Directory]()
    blockingly:
      val dir = open(factory(n, (_, _, _, _) => late.future), indexSettings())
      val thrown = AtomicReference[Throwable]()
      val interrupted = AtomicReference[Boolean](false)
      val t = new Thread(() =>
        try dir.listAll()
        catch case e: Throwable => thrown.set(e)
        interrupted.set(Thread.currentThread.isInterrupted))
      t.start()
      Thread.sleep(200)
      t.interrupt()
      t.join(5000)
      dir.close()
      thrown.get shouldBe an[IOException]
      thrown.get.getCause shouldBe an[InterruptedException]
      interrupted.get shouldBe true

  atest("shards opened together share one wait for the node's connection"):
    val n = aspenNode
    val connected = new CountDownLatch(1)
    val calls = new java.util.concurrent.atomic.AtomicInteger(0)
    blockingly:
      val f = AspenDirectoryFactory(_ =>
        calls.incrementAndGet()
        connected.await()
        Some(n), () => true, 5.seconds)
      val dirs = Seq.fill(5)(open(f, indexSettings()))
      try
        Thread.sleep(300)
        calls.get shouldBe 1
        connected.countDown()
        all(dirs.map(_.listAll().toSeq)) shouldBe empty
      finally dirs.foreach(_.close())

  atest("an open past its outer bound fails the first use, and the directory opened late is closed"):
    val n = aspenNode
    val late = Promise[Directory]()
    val closed = Promise[Unit]()
    blockingly:
      val f = AspenDirectoryFactory(_ => Some(n), () => true, 5.seconds, (_, _, _, _) => late.future,
        openTimeout = _ => 300.millis)
      val dir = open(f, indexSettings())
      val e = intercept[IOException](dir.listAll())
      (e.getMessage + Option(e.getCause).map(_.getMessage).getOrElse("")) should include("did not finish within")
      late.success(closeObserved(closed))
      dir.close()
    .flatMap(_ => closed.future)
    .map(_ => succeed)

  test("the default outer bound on an open is four Aspen I/O timeouts and a lease"):
    val o = AspenNode.directoryOptions("node-a")
    AspenDirectoryFactory.openTimeout(o) shouldBe o.ioTimeout * 4 + o.leaseExpiry

  atest("the data-set size is 0 while the open is pending"):
    val n = aspenNode
    val late = Promise[Directory]()
    blockingly:
      val dir = open(factory(n, (_, _, _, _) => late.future), indexSettings())
      try
        val (size, took) = timed(dir.asInstanceOf[ByteSizeDirectory].estimateDataSetSizeInBytes())
        size shouldBe 0
        took should be < 100.millis
      finally dir.close()

  atest("a directory opened but refused (no AspenDirectory inside) is closed, not leaked with its lease"):
    val n = aspenNode
    val closed = Promise[Unit]()
    blockingly:
      val dir = open(factory(n, (_, _, _, _) => Future.successful(closeObserved(closed))), indexSettings())
      val e = intercept[IOException](dir.listAll())
      e.getCause.getMessage should include("Expected an AspenDirectory")
      dir.close()
    .flatMap(_ => closed.future)
    .map(_ => succeed)

  atest("the translog finds the AspenDirectory under a pending directory"):
    val n = aspenNode
    blockingly:
      val dir = open(factory(n), indexSettings())
      try
        val pending = FilterDirectory.unwrap(dir)
        pending shouldBe an[AspenPendingDirectory]
        AspenTranslogProvider.aspenDirectoryOf(dir, "shard 0") shouldBe aspenOf(dir)
      finally dir.close()

  atest("a create that loses a race to another node's opens the winner's index"):
    val n = aspenNode
    blockingly:
      val settings = indexSettings()
      val name = AspenDirectoryFactory.indexName(settings.getUUID, 0)
      val both = Future.sequence(Seq.fill(2)(AspenDirectoryFactory.openOrCreate(n, name, n.options, () => true)))(
        implicitly, executionContext)
      val dirs = scala.concurrent.Await.result(both, 30.seconds)
      try dirs.map(d => aspenOf(d).index.name) shouldBe Seq(name, name)
      finally dirs.foreach(_.close())
