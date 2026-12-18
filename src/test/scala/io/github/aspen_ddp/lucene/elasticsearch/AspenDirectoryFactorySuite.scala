package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexConfig}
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
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}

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

  private def aspenOf(d: Directory): AspenDirectory = FilterDirectory.unwrap(d).asInstanceOf[AspenDirectory]

  test("a shard's Aspen index is named elasticsearch/<index UUID>/<shard>"):
    assert(AspenDirectoryFactory.indexName("u1", 3) == "elasticsearch/u1/3")

  atest("a primary's directory is created in Aspen under its name, at the shard's primary term, as a ByteSizeDirectory"):
    val n = aspenNode
    blockingly:
      val settings = indexSettings(term = 7)
      val dir = open(AspenDirectoryFactory(_ => Some(n)), settings)
      try
        dir shouldBe a[ByteSizeDirectory]
        aspenOf(dir).lockToken shouldBe 7
        val out = dir.createOutput("f", IOContext.DEFAULT)
        out.writeBytes(Array.fill[Byte](100)(1), 100)
        out.close()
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
      val first = open(AspenDirectoryFactory(_ => Some(n)), settings)
      val out = first.createOutput("kept", IOContext.DEFAULT)
      out.writeInt(42)
      out.close()
      first.close()
      val second = open(AspenDirectoryFactory(_ => Some(n)), indexSettings(term = 2, uuid = settings.getUUID))
      try second.listAll() should contain("kept")
      finally second.close()

  atest("a replica's directory is refused until copy-free replicas"):
    val n = aspenNode
    blockingly:
      val e = intercept[IllegalStateException](open(AspenDirectoryFactory(_ => Some(n)), indexSettings(), primary = false))
      e.getMessage should include("copy-free replicas")

  atest("a node without aspen.client.config fails the shard, naming the setting"):
    blockingly:
      val e = intercept[IllegalStateException](open(AspenDirectoryFactory(_ => None), indexSettings()))
      e.getMessage should include("aspen.client.config")

  atest("the connection wait is the applier's bound, passed to the node accessor"):
    val asked = AtomicReference[FiniteDuration]()
    blockingly:
      val factory = AspenDirectoryFactory(d => { asked.set(d); throw new IOException("unreachable") })
      intercept[IOException](open(factory, indexSettings()))
      asked.get shouldBe AspenDirectoryFactory.ConnectWait

  atest("an open past the timeout fails the shard, and the directory opened late is closed"):
    val n = aspenNode
    val late = Promise[Directory]()
    val closed = Promise[Unit]()
    blockingly:
      val factory = AspenDirectoryFactory(_ => Some(n), openTimeout = 300.millis,
        openDirectory = (_, _, _) => late.future)
      val e = intercept[IOException](open(factory, indexSettings()))
      e.getMessage should include("did not finish within")
      late.success(new FilterDirectory(new org.apache.lucene.store.ByteBuffersDirectory()):
        override def close(): Unit =
          closed.trySuccess(())
          super.close())
    .flatMap(_ => closed.future)
    .map(_ => succeed)

  atest("a directory opened but refused (no AspenDirectory inside) is closed, not leaked with its lease"):
    val n = aspenNode
    val closed = AtomicReference(false)
    blockingly:
      val factory = AspenDirectoryFactory(_ => Some(n), openDirectory = (_, _, _) =>
        Future.successful(new FilterDirectory(new org.apache.lucene.store.ByteBuffersDirectory()):
          override def close(): Unit =
            closed.set(true)
            super.close()))
      val e = intercept[IOException](open(factory, indexSettings()))
      e.getCause.getMessage should include("Expected an AspenDirectory")
      closed.get shouldBe true

  atest("a create that loses a race to another node's opens the winner's index"):
    val n = aspenNode
    blockingly:
      val settings = indexSettings()
      val name = AspenDirectoryFactory.indexName(settings.getUUID, 0)
      val both = Future.sequence(Seq.fill(2)(AspenDirectoryFactory.openOrCreate(n, name, n.options)))(
        implicitly, executionContext)
      val dirs = scala.concurrent.Await.result(both, 30.seconds)
      try dirs.map(d => aspenOf(d).index.name) shouldBe Seq(name, name)
      finally dirs.foreach(_.close())
