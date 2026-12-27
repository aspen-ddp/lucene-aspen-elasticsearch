package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.{LaggingStores, TestNetwork}
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, IndexConfig, MirrorOptions}
import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{IndexWriter, IndexWriterConfig, NoDeletionPolicy}
import org.apache.lucene.store.Directory
import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.cluster.routing.{RecoveryPriority, RecoverySource, ShardRouting, UnassignedInfo}
import org.elasticsearch.common.lucene.Lucene
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.IOUtils
import org.elasticsearch.index.shard.{ShardId, ShardPath}
import org.elasticsearch.index.{IndexSettings, IndexVersion}

import java.nio.file.{Files, Path}
import java.util.UUID
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.Try

/** What a shard's directory reads of the last commit before anything takes `write.lock`, as Elasticsearch's recovery
  * does, while some of Aspen's stores have not applied that commit yet. See "The store" in docs/Design.md, and
  * lucene-aspen's `WriterTakeoverSuite`
  */
class AspenPrimaryReadsSuite extends AspenElasticsearchSuite with LaggingStores:
  /** The client knows its own commits, as a production one does; `LaggingStores` makes it forget the old primary's,
    * which another node's client would not know
    */
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  /** Of a node, whose shards have a mirror if it is hot. No lease renewal comes in between: its transactions would be
    * held back with the commit. The files a copy opens it also registers as read, which here waits for `ioTimeout`
    */
  private def factory(hot: Boolean): AspenDirectoryFactory =
    val options = AspenNode.directoryOptions("node").copy(leaseRenewInterval = 20.seconds, leaseExpiry = 60.seconds,
      ioTimeout = 3.seconds)
    val mirror = Option.when(hot): (path: ShardPath) =>
      MirrorOptions(os.Path(AspenMirrors.folder(path)), waitOnOpen = false, minFreeBytes = () => 0L)
    val node = new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096), options, mirror = mirror)(
      using executionContext)
    AspenDirectoryFactory(_ => Some(node), () => true, 5.seconds, hot = () => hot)

  /** Shard 0 of index `uuid` at primary term `term`, opened under `root` */
  private def open(uuid: String, term: Long, root: Path, primary: Boolean = true, hot: Boolean = false): Directory =
    val settings = new IndexSettings(IndexMetadata.builder("aspen-index").settings(Settings.builder()
      .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, uuid)
      .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1).put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
      .put(AspenStoreSettings.Enabled.getKey, true)).primaryTerm(0, term).build(), Settings.EMPTY)
    val routing = ShardRouting.newUnassigned(new ShardId(settings.getIndex, 0), primary,
      if primary then RecoverySource.ExistingStoreRecoverySource.INSTANCE
      else RecoverySource.PeerRecoverySource.INSTANCE,
      new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"),
      if primary then ShardRouting.Role.DEFAULT else ShardRouting.Role.SEARCH_ONLY,
      RecoveryPriority.UNASSIGNED_EXPECTED).initialize("node", null, ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)
    factory(hot).newDirectory(settings, AspenMirrorsSuite.shardPath(root, uuid, 0), routing)

  private def doc(id: String): Document =
    val d = new Document()
    d.add(new StringField("id", id, Field.Store.YES))
    d

  /** The number of documents in the last commit that a new copy of a shard finds, of the two there are, and whether it
    * waited for the stores. The last one was made, and acknowledged, while all stores but one had yet to apply it
    */
  private def found(primary: Boolean, hot: Boolean): Future[(Int, Boolean)] =
    given ExecutionContext = executionContext
    val uuid = UUID.randomUUID().toString
    val root = Files.createTempDirectory("aspen-primary-reads")
    val waits = Promise[Boolean]()
    val run =
      for
        (old, writer) <- blockingly:
          val old = open(uuid, 1, root.resolve("old"))
          // Deleting the first commit would wait for the second
          val w = new IndexWriter(old, new IndexWriterConfig().setIndexDeletionPolicy(NoDeletionPolicy.INSTANCE))
          w.addDocument(doc("1"))
          w.commit()
          w.addDocument(doc("2"))
          // Leaves the rename of the segments file, a single transaction
          w.prepareCommit()
          (old, w)
        index <- AspenIndex.open(client, AspenDirectoryFactory.indexName(uuid, 0))
        node <- index.files.rootManager.getRootNode().map(_._3.get.pointer)
        // The leader applies a transaction when it decides it: the last store
        _ = net.unreachableStores = (0 until testIda.width - 1).map(i => StoreId(node.poolId, i.toByte)).toSet
        release <- acknowledgedOnly(blockingly(writer.commit()): Future[Unit])
        _ = net.unreachableStores = Set()
        _ = net.observeRead = r =>
          if r.awaitCommit.nonEmpty && r.objectPointer.id == node.id then waits.trySuccess(true)
        reading = blockingly:
          val d = open(uuid, 2, root.resolve("new"), primary, hot)
          (Lucene.readSegmentInfos(d).totalMaxDoc(), d)
        _ = reading.onComplete(_ => waits.trySuccess(false))
        waited <- waits.future
        _ = net.observeRead = _ => ()
        _ = release()
        (docs, d) <- reading
        _ <- blockingly:
          d.close()
          Try(writer.rollback())
          old.close()
      yield (docs, waited)
    run.andThen(_ => IOUtils.rm(root))

  for hot <- List(false, true) do
    atest(s"a primary reads the last commit before it takes the lock, though stores lag behind it, hot: $hot"):
      found(primary = true, hot).map(_ should be ((2, true)))(using executionContext)

  atest("a search replica does not wait for lagging stores: it reads the commit before"):
    found(primary = false, hot = false).map(_ should be ((1, false)))(using executionContext)

  atest("only primaries read settled, on hot and warm nodes"):
    blockingly:
      val root = Files.createTempDirectory("aspen-primary-reads")
      val uuid = UUID.randomUUID().toString
      try
        for primary <- List(true, false); hot <- List(false, true) do
          val d = open(uuid, 1, root.resolve(s"$primary-$hot"), primary, hot)
          try AspenTranslogProvider.aspenDirectoryOf(d, "the test").options.settledReads should be (primary)
          finally d.close()
        succeed
      finally IOUtils.rm(root)
