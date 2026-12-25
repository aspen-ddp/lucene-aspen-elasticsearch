package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexConfig, MirrorOptions, NoSuchIndex}
import org.apache.lucene.store.{Directory, FilterDirectory, IOContext}
import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.cluster.routing.{RecoveryPriority, RecoverySource, ShardRouting, UnassignedInfo}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.IOUtils
import org.elasticsearch.env.ShardLock
import org.elasticsearch.index.{IndexSettings, IndexVersion}
import org.elasticsearch.index.shard.{ShardId, ShardPath}
import org.elasticsearch.index.store.{ByteSizeDirectory, Store}

import java.io.IOException
import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try
import scala.concurrent.{Await, ExecutionContext, Future, Promise, blocking}

class AspenDirectoryFactorySuite extends AspenElasticsearchSuite:
  private def aspenNode: AspenNode =
    new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096),
      AspenNode.directoryOptions("node-a"))(using executionContext)

  /** A hot node: each shard's mirror options from `mirror` */
  private def hotNode(mirror: ShardPath => MirrorOptions): AspenNode =
    new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096), AspenNode.directoryOptions("node-a"),
      mirror = Some(mirror))(using executionContext)

  /** A hot node's mirror under the shard's folder, with the free-space floor `floor` */
  private def hotNode(floor: Long = 0L): AspenNode =
    hotNode(sp => MirrorOptions(os.Path(AspenMirrors.folder(sp)), waitOnOpen = false, minFreeBytes = () => floor))

  /** Index settings of a one-shard Aspen index whose shard 0 has primary term `term` (closed if `closed`) */
  private def indexSettings(term: Long = 1, uuid: String = UUID.randomUUID().toString, closed: Boolean = false)
      : IndexSettings =
    val md = IndexMetadata.builder("aspen-index")
      .state(if closed then IndexMetadata.State.CLOSE else IndexMetadata.State.OPEN)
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

  /** A primary's routing of shard 0 of `settings`' index, with `role`, initializing on node-a */
  private def primaryRouting(settings: IndexSettings, role: ShardRouting.Role = ShardRouting.Role.DEFAULT)
      : ShardRouting =
    ShardRouting.newUnassigned(new ShardId(settings.getIndex, 0), true,
      RecoverySource.EmptyStoreRecoverySource.INSTANCE, new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"),
      role, RecoveryPriority.UNASSIGNED_EXPECTED)
      .initialize("node-a", null, ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)

  /** Opens shard 0 of `settings`' index through `factory` at `path` (which the caller keeps), as a primary */
  private def openAt(factory: AspenDirectoryFactory, settings: IndexSettings, path: ShardPath): Directory =
    factory.newDirectory(settings, path, primaryRouting(settings))

  /** Runs `body` with the shard path of shard 0 of index `uuid` under a temp dir laid out as a node's data path, then
    * deletes the dir
    */
  private def withShardPath[T](uuid: String)(body: ShardPath => T): T =
    val root = Files.createTempDirectory("aspen-shard-path")
    try body(AspenMirrorsSuite.shardPath(root, uuid, 0))
    finally AspenMirrorsSuite.cleanUp(root)

  /** Leaves a mirror folder with a file under shard `path`, as a node that was hot leaves it */
  private def leaveMirror(path: ShardPath): Path =
    val folder = AspenMirrors.folder(path)
    Files.write(Files.createDirectories(folder.resolve("old-index-id")).resolve("file-1"), Array.fill[Byte](64)(1))
    folder

  /** The entries of the trash folder under `path`'s root data path */
  private def trashEntries(path: ShardPath): Seq[String] =
    val trash = AspenMirrors.trash(path.getRootDataPath)
    if !Files.exists(trash) then Seq.empty
    else
      val s = Files.list(trash)
      try s.iterator.asScala.map(_.getFileName.toString).toSeq
      finally s.close()

  /** Commits one document to shard 0 of `settings`' index at `path` through a remote directory */
  private def commitDoc(n: AspenNode, settings: IndexSettings, path: ShardPath): Unit =
    import org.apache.lucene.document.{Document, Field, StringField}
    import org.apache.lucene.index.{IndexWriter, IndexWriterConfig}
    val dir = openAt(factory(n), settings, path)
    try
      val w = new IndexWriter(dir, new IndexWriterConfig())
      try
        val d = new Document()
        d.add(new StringField("id", "1", Field.Store.YES))
        w.addDocument(d)
        w.commit()
      finally w.close()
    finally dir.close()

  /** The `AspenDirectory` under `d`, waiting for a pending open */
  private def aspenOf(d: Directory): AspenDirectory =
    FilterDirectory.unwrap(d) match
      case p: AspenPendingDirectory => FilterDirectory.unwrap(p.directory).asInstanceOf[AspenDirectory]
      case other => other.asInstanceOf[AspenDirectory]

  test("a shard's Aspen index is named elasticsearch/<index UUID>/<shard>"):
    assert(AspenDirectoryFactory.indexName("u1", 3) == "elasticsearch/u1/3")

  /** A factory over `n`, with the test's open; hot when `n` has a mirror */
  private def factory(n: AspenNode,
                      openDirectory: AspenDirectoryFactory.Opener =
                        AspenDirectoryFactory.openOrCreate): AspenDirectoryFactory =
    AspenDirectoryFactory(_ => Some(n), () => true, 5.seconds, openDirectory, hot = () => n.mirror.isDefined)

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

  atest("on a hot node an open index's shard opens with a mirror under its shard folder, without waiting"):
    val settings = indexSettings()
    blockingly:
      withShardPath(settings.getUUID): path =>
        commitDoc(aspenNode, settings, path)
        // The node asks to wait on open, and the floor holds every download back: the open never waits for it
        val held = hotNode(sp => MirrorOptions(os.Path(AspenMirrors.folder(sp)), waitOnOpen = true,
          minFreeBytes = () => Long.MaxValue))
        val seen = AtomicReference[DirectoryOptions]()
        val f = factory(held, (n, name, o, mayCreate) =>
          seen.set(o)
          AspenDirectoryFactory.openOrCreate(n, name, o, mayCreate))
        val (dir, took) = timed(openAt(f, settings, path))
        try
          took should be < 1.second
          dir.listAll().exists(_.startsWith("segments_")) shouldBe true
          val mirror = seen.get.mirror.getOrElse(fail("the hot node's directory has no mirror"))
          mirror.path shouldBe os.Path(path.getDataPath.resolve("aspen-mirror"))
          mirror.waitOnOpen shouldBe false
          assert(Files.isDirectory(AspenMirrors.folder(path)))
          aspenOf(dir).localBytes shouldBe 0L
          AspenMirrors.inUse(AspenMirrors.folder(path)) shouldBe true
        finally dir.close()

  atest("an index-only primary's directory opens without warming or a mirror, on a hot node too"):
    val n = hotNode()
    val seen = AtomicReference[DirectoryOptions]()
    val f = factory(n, (node, name, o, mayCreate) =>
      seen.set(o)
      AspenDirectoryFactory.openOrCreate(node, name, o, mayCreate))
    blockingly:
      val uuid = UUID.randomUUID().toString
      withShardPath(uuid): path =>
        val settings = indexSettings(uuid = uuid)
        val folder = leaveMirror(path)
        val indexOnly = f.newDirectory(settings, path, primaryRouting(settings, ShardRouting.Role.INDEX_ONLY))
        try
          indexOnly.listAll()
          seen.get.prewarm.enabled shouldBe false
          seen.get.mirror shouldBe None
          Files.exists(folder) shouldBe false
          AspenMirrors.inUse(folder) shouldBe false
        finally indexOnly.close()
        val searchable = openAt(f, settings, path)
        try
          searchable.listAll()
          seen.get.prewarm.enabled shouldBe true
          seen.get.mirror should not be empty
          AspenMirrors.inUse(folder) shouldBe true
        finally searchable.close()

  atest("a closed index's shard on a hot node keeps its mirror: nothing downloads again"):
    val settings = indexSettings()
    blockingly:
      withShardPath(settings.getUUID): path =>
        commitDoc(aspenNode, settings, path)
        val f = factory(hotNode())
        val folder = AspenMirrors.folder(path)
        val first = openAt(f, settings, path)
        val bytes =
          try
            assert(aspenOf(first).waitUntilLocal(30.seconds))
            aspenOf(first).localBytes
          finally first.close()
        bytes should be > 0L
        val closed = openAt(f, indexSettings(uuid = settings.getUUID, closed = true), path)
        try
          closed.listAll().exists(_.startsWith("segments_")) shouldBe true
          aspenOf(closed).options.mirror.map(_.path) shouldBe Some(os.Path(folder))
          assert(aspenOf(closed).waitUntilLocal(30.seconds))
          // Counted on the node's disk while closed
          aspenOf(closed).localBytes shouldBe bytes
          AspenMirrors.inUse(folder) shouldBe true
        finally closed.close()
        assert(Files.isDirectory(folder))

  atest("a custom index.data_path shard on a hot node opens remote, with no mirror"):
    val settings = indexSettings()
    blockingly:
      val root = Files.createTempDirectory("aspen-custom-data-path")
      try
        val uuid = settings.getUUID
        val dataPath = Files.createDirectories(root.resolve("custom").resolve(uuid).resolve("0"))
        val statePath = Files.createDirectories(root.resolve("node").resolve("indices").resolve(uuid).resolve("0"))
        val path = new ShardPath(true, dataPath, statePath, new ShardId(settings.getIndex, 0))
        val seen = AtomicReference[DirectoryOptions]()
        val f = factory(hotNode(), (n, name, o, mayCreate) =>
          seen.set(o)
          AspenDirectoryFactory.openOrCreate(n, name, o, mayCreate))
        val dir = openAt(f, settings, path)
        try
          dir.listAll()
          seen.get.mirror shouldBe None
          aspenOf(dir).localMirror shouldBe empty
          AspenMirrors.inUse(AspenMirrors.folder(path)) shouldBe false
          assert(!Files.exists(AspenMirrors.folder(path)))
        finally dir.close()
      finally
        // The background sweep of the custom root's trash may still be running
        Thread.sleep(200)
        IOUtils.rm(root)

  atest("a closed index's shard on a hot node, reopened, reuses its mirror"):
    val settings = indexSettings()
    blockingly:
      withShardPath(settings.getUUID): path =>
        commitDoc(aspenNode, settings, path)
        val f = factory(hotNode())
        val folder = AspenMirrors.folder(path)
        val first = openAt(f, settings, path)
        try assert(aspenOf(first).waitUntilLocal(30.seconds))
        finally first.close()
        val closed = openAt(f, indexSettings(uuid = settings.getUUID, closed = true), path)
        try closed.listAll().exists(_.startsWith("segments_")) shouldBe true
        finally closed.close()
        assert(Files.isDirectory(folder))
        val files = Files.list(folder).toList.size
        val reopened = openAt(f, indexSettings(term = 2, uuid = settings.getUUID), path)
        try
          aspenOf(reopened).options.mirror.map(_.path) shouldBe Some(os.Path(folder))
          // Local at once: the closed index's mirror was kept, so the open shows it without downloading
          assert(aspenOf(reopened).waitUntilLocal(1.second))
          aspenOf(reopened).localBytes should be > 0L
        finally reopened.close()
        Files.list(folder).toList.size shouldBe files

  atest("a warm node's shard opens remote and moves a leftover mirror out, never one open in this JVM"):
    val settings = indexSettings()
    blockingly:
      withShardPath(settings.getUUID): path =>
        val folder = AspenMirrors.folder(path)
        val hot = openAt(factory(hotNode()), settings, path)
        try
          hot.listAll()
          val warm = openAt(factory(aspenNode), settings, path)
          // Opened remote while the hot directory still holds the folder: the open's own failure (its lock) is not
          // the point here, only that the folder stays
          Try(warm.listAll())
          warm.close()
          assert(Files.isDirectory(folder))
        finally hot.close()
        val warm = openAt(factory(aspenNode), indexSettings(term = 2, uuid = settings.getUUID), path)
        try
          warm.listAll()
          aspenOf(warm).options.mirror shouldBe None
          assert(!Files.exists(folder))
        finally warm.close()

  atest("the leftover move happens off the applier thread"):
    val settings = indexSettings()
    val connected = new CountDownLatch(1)
    blockingly:
      withShardPath(settings.getUUID): path =>
        val folder = leaveMirror(path)
        val n = aspenNode
        val f = AspenDirectoryFactory(_ =>
          connected.await()
          Some(n), () => true, 5.seconds)
        val dir = openAt(f, settings, path)
        try
          // newDirectory returned while the open's thread is held: the folder has not moved yet
          assert(Files.exists(folder))
          trashEntries(path) shouldBe empty
          connected.countDown()
          dir.listAll()
          assert(!Files.exists(folder))
        finally dir.close()

  /** A store over `dir`, as Elasticsearch builds a shard's */
  private def store(settings: IndexSettings, dir: Directory): Store =
    val shardId = new ShardId(settings.getIndex, 0)
    new Store(shardId, settings, dir, new ShardLock(shardId):
      override protected def closeInternal(): Unit = ())

  atest("estimateSizeInBytes reports the mirror's local bytes through the store's wrappers"):
    val settings = indexSettings()
    blockingly:
      withShardPath(settings.getUUID): path =>
        commitDoc(aspenNode, settings, path)
        // Wrapped, as the test plugin's directories are
        val f = factory(hotNode(), (n, name, o, mayCreate) =>
          AspenDirectoryFactory.openOrCreate(n, name, o, mayCreate)
            .map(d => new FilterDirectory(d) {}: Directory)(using executionContext))
        val dir = openAt(f, settings, path)
        val s = store(settings, dir)
        try
          val aspen = aspenOf(dir)
          assert(aspen.waitUntilLocal(30.seconds))
          aspen.localBytes should be > 0L
          dir.asInstanceOf[ByteSizeDirectory].estimateSizeInBytes() shouldBe aspen.localBytes
          s.stats(0L, identity).sizeInBytes shouldBe aspen.localBytes
        finally s.close()
        // A remote shard's directory: nothing local
        val remote = openAt(factory(aspenNode), indexSettings(term = 2, uuid = settings.getUUID), path)
        try
          remote.listAll()
          remote.asInstanceOf[ByteSizeDirectory].estimateSizeInBytes() shouldBe 0L
        finally remote.close()

  atest("estimateSizeInBytes is 0 at once while the open is pending"):
    val settings = indexSettings()
    val late = Promise[Directory]()
    blockingly:
      withShardPath(settings.getUUID): path =>
        val dir = openAt(factory(hotNode(), (_, _, _, _) => late.future), settings, path)
        val s = store(settings, dir)
        try
          val (stats, took) = timed(s.stats(0L, identity))
          stats.sizeInBytes shouldBe 0L
          took should be < 1.second
        finally
          s.close()
          late.tryFailure(new IOException("test over"))
