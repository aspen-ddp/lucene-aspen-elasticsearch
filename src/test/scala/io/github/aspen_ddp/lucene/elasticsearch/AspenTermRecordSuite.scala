package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.client.TransactionOutcomeUnknown
import io.github.aspen_ddp.aspen.common.network.{TxMessage, TxPrepare}
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.transaction.TransactionDescription
import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexConfig}
import org.apache.lucene.store.IOContext

import java.io.IOException
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.Using

class AspenTermRecordSuite extends AspenElasticsearchSuite:
  import AspenTermRecord.{RegistryNamespace, openOrCreate, stateIndexName}

  private given ExecutionContext = executionContext

  private val Cluster = "cluster-a"
  private val IndexName = "elasticsearch-cluster/cluster-a"

  private val NeverCommitted = "a claim that never committed is retried, not taken for another's of the same owner"
  private val IndexNeverCommitted = "a create of the state index that never committed is retried"

  /** In the tests that lose a transaction for good, its client gives up 2 s past a short horizon, not after 22 s */
  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    if name == NeverCommitted || name == IndexNeverCommitted then
      TestNetwork.HostOptions(transactionHorizon = 1.second, driveHeartbeat = Some(50.millis))
    else
      testHostOptions

  private def node(ioTimeout: FiniteDuration = 60.seconds): AspenNode =
    AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096), DirectoryOptions(ioTimeout = ioTimeout))

  private def record(ioTimeout: FiniteDuration = 60.seconds): Future[AspenTermRecord] =
    openOrCreate(node(ioTimeout), Cluster)

  private def isRegistered(namespace: String): Future[Boolean] =
    client.getRegisteredId(namespace, IndexName).map(_ => true).recover { case _: NoSuchElementException => false }

  /** Whether the state index and the term record are registered */
  private def registered(): Future[(Boolean, Boolean)] =
    isRegistered(AspenIndex.RegistryNamespace).zip(isRegistered(RegistryNamespace))

  private def writes(id: ObjectId)(txd: TransactionDescription): Boolean =
    txd.allReferencedObjectsSet.exists(_.id == id)

  /** Keeps every message of the client's next transaction that `matching` accepts from the stores. Completes with its
    * prepares, once all are sent; `net.deliverTransactionMessage` delivers one late
    */
  private def loseNext(matching: TransactionDescription => Boolean): Future[List[TxMessage]] =
    val all = Promise[List[TxMessage]]()
    var held = List.empty[TxPrepare]
    net.dropTxMessage =
      case p: TxPrepare if p.fromClient && held.headOption.fold(matching(p.txd))(_.transactionId == p.transactionId) =>
        held = p :: held
        if held.size == p.txd.allDataStores.size then
          all.success(held.reverse)
        true
      case _ => false
    all.future.map: prepares =>
      val id = prepares.head.transactionId
      net.dropTxMessage = m => m.transactionId == id
      prepares

  /** Runs `body` before the next retry of a transaction of unknown outcome, once */
  private def beforeRetryOfUnknown(body: => Future[Any]): Unit =
    val tclient = client.asInstanceOf[TestNetwork.TClient]
    tclient.beforeRetry =
      case _: TransactionOutcomeUnknown =>
        tclient.beforeRetry = _ => Future.unit
        body.map(_ => ())
      case _ => Future.unit

  atest("a new record is at term 0 without an owner, and names its node and its index"):
    val n = node()
    for
      r <- openOrCreate(n, Cluster)
      state <- r.read()
      index <- AspenIndex.open(client, IndexName)
    yield
      state should be (TermState(0, "", 0, 0))
      r.node should be theSameInstanceAs n
      r.stateIndexName should be (index.name)

  atest("a claim is granted the higher of the term proposed and the next one"):
    for
      r <- record()
      first <- r.claim(1, "node-a")
      jump <- r.claim(10, "node-b")
      behind <- r.claim(3, "node-c")
      again <- r.claim(11, "node-c")
      state <- r.read()
    yield
      List(first, jump, behind, again) should be (List(1, 10, 11, 12))
      state should be (TermState(12, "node-c", 0, 0))

  atest("20 concurrent claims are granted distinct terms, without gaps"):
    for
      r <- record()
      granted <- Future.traverse((1 to 20).toList)(i => r.claim(1, s"node-${i % 3}"))
      state <- r.read()
    yield
      granted.sorted should be ((1 to 20).toList)
      state.term should be (20)
      state.owner should be (s"node-${(granted.indexOf(20L) + 1) % 3}")

  atest("no term follows the highest one: the claim fails and changes nothing"):
    for
      r <- record()
      _ <- r.claim(Long.MaxValue, "node-a")
      e <- r.claim(1, "node-b").failed
      state <- r.read()
    yield
      e shouldBe an [IOException]
      state should be (TermState(Long.MaxValue, "node-a", 0, 0))

  atest("a heartbeat is recorded at the current term, and a claim leaves it"):
    for
      r <- record()
      _ <- r.claim(4, "node-a")
      _ <- r.heartbeat(4, 1000)
      beating <- r.read()
      _ <- r.claim(5, "node-b")
      claimed <- r.read()
    yield
      beating should be (TermState(4, "node-a", 4, 1000))
      claimed should be (TermState(5, "node-b", 4, 1000))

  atest("a heartbeat at an old or a future term fails TermSuperseded and changes nothing"):
    for
      r <- record()
      _ <- r.claim(1, "node-a")
      _ <- r.heartbeat(1, 1000)
      _ <- r.claim(2, "node-b")
      before <- client.read(r.pointer)
      old <- r.heartbeat(1, 2000).failed
      future <- r.heartbeat(3, 2000).failed
      after <- client.read(r.pointer)
    yield
      old shouldBe a [TermSuperseded]
      old.getMessage should include (Cluster)
      future shouldBe a [TermSuperseded]
      after.revision should be (before.revision)

  atest("a heartbeat overtaken by a claim between its read and its write never undoes the claim"):
    for
      r <- record()
      _ <- r.claim(1, "node-a")
      lost = loseNext(writes(r.pointer.id))
      beating = r.heartbeat(1, 1000)
      prepares <- lost
      _ = net.dropTxMessage = _ => false
      granted <- r.claim(2, "node-b")
      _ = prepares.foreach(net.deliverTransactionMessage)
      e <- beating.failed
      state <- r.read()
    yield
      granted should be (2)
      e shouldBe a [TermSuperseded]
      state should be (TermState(2, "node-b", 0, 0))

  atest("a heartbeat of unknown outcome is written again"):
    for
      r <- record()
      _ <- r.claim(1, "node-a")
      _ = net.reportCommitAsUnknown(writes(r.pointer.id))
      _ <- r.heartbeat(1, 1000)
      state <- r.read()
    yield
      net.pendingUnknownCommits should be (0)
      state should be (TermState(1, "node-a", 1, 1000))

  atest("a claim of unknown outcome that committed is recognised by reading the record"):
    for
      r <- record()
      _ = net.reportCommitAsUnknown(writes(r.pointer.id))
      granted <- r.claim(1, "node-a")
      state <- r.read()
    yield
      net.pendingUnknownCommits should be (0)
      granted should be (1)
      state should be (TermState(1, "node-a", 0, 0))

  atest("a claim of unknown outcome that was superseded is granted a new term, though its owner holds the record"):
    var meanwhile = 0L
    for
      r <- record()
      _ = net.reportCommitAsUnknown(writes(r.pointer.id))
      _ = beforeRetryOfUnknown(r.claim(1, "node-a").map(t => meanwhile = t))
      granted <- r.claim(1, "node-a")
      state <- r.read()
    yield
      meanwhile should be (2)
      granted should be (3)
      state should be (TermState(3, "node-a", 0, 0))

  atest(NeverCommitted):
    var meanwhile = 0L
    for
      r <- record()
      lost = loseNext(writes(r.pointer.id))
      _ = beforeRetryOfUnknown(r.claim(1, "node-a").map(t => meanwhile = t))
      granted <- r.claim(1, "node-a")
      prepares <- lost
      _ = net.dropTxMessage = _ => false
      // The lost attempt reaches the stores after all: its revision is gone
      _ = prepares.foreach(net.deliverTransactionMessage)
      state <- r.read()
    yield
      meanwhile should be (1)
      granted should be (2)
      state should be (TermState(2, "node-a", 0, 0))

  atest("a claim of unknown outcome that cannot be settled fails, and its term is not granted again"):
    val stores = net.stores.map(_.storeId).toSet
    for
      _ <- record()
      r <- record(1.second)
      _ = net.reportCommitAsUnknown(writes(r.pointer.id))
      _ = beforeRetryOfUnknown(Future.successful(net.readSilencedStores = stores))
      e <- within(10.seconds, "the claim")(r.claim(1, "node-a").failed)
      _ = net.readSilencedStores = Set()
      next <- r.claim(1, "node-a")
    yield
      e shouldBe an [IOException]
      e.getMessage should include (Cluster)
      next should be (2)

  atest("concurrent opens on an empty Aspen all end with one index and one record"):
    for
      records <- Future.traverse((1 to 8).toList)(_ => record())
      granted <- Future.traverse(records)(_.claim(1, "node-a"))
      names <- client.listRegisteredIds(RegistryNamespace)
      indexes <- client.listRegisteredIds(AspenIndex.RegistryNamespace)
    yield
      records.map(_.pointer.id).toSet should have size 1
      granted.sorted should be ((1 to 8).toList)
      names.map(_._1) should be (List(IndexName))
      indexes.map(_._1) should be (List(IndexName))

  atest("creates of unknown outcome that committed are recognised"):
    // The index's create is the first transaction, the record's the second
    net.reportCommitAsUnknown(_ => true, 2)
    for
      r <- record()
      _ = net.pendingUnknownCommits should be (0)
      again <- record()
      state <- r.read()
    yield
      again.pointer should be (r.pointer)
      state.term should be (0)

  atest(IndexNeverCommitted):
    val lost = loseNext(_ => true)
    for
      r <- record()
      _ <- lost
      granted <- r.claim(1, "node-a")
      found <- registered()
    yield
      granted should be (1)
      found should be ((true, true))

  atest("an index left without a record by a crash is completed"):
    for
      index <- newIndex(IndexName)
      r <- record()
      opened <- AspenIndex.open(client, r.stateIndexName)
      granted <- r.claim(1, "node-a")
    yield
      opened.id should be (index.id)
      granted should be (1)

  atest("an index with files but no record fails ClusterStateDamaged and creates nothing"):
    for
      index <- newIndex(IndexName)
      _ <- blockingly:
        val d = AspenDirectory.open(index)(using executionContext)
        try Using.resource(d.createOutput("segments_1", IOContext.DEFAULT))(_.writeByte(1))
        finally d.close()
      e <- record().failed
      found <- registered()
    yield
      e.getClass should be (classOf[ClusterStateDamaged])
      e.getMessage should include (Cluster)
      found should be ((true, false))

  atest("a record without its state index fails ClusterStateMissing and creates nothing"):
    for
      r <- record()
      _ <- r.claim(7, "node-a")
      _ <- AspenIndex.delete(client, IndexName, force = true)
      e <- record().failed
      found <- registered()
      state <- r.read()
    yield
      e shouldBe a [ClusterStateMissing]
      e.getMessage should include (Cluster)
      found should be ((false, true))
      state.term should be (7)

  atest("an unreachable Aspen fails the call and creates nothing"):
    for
      e <- within(10.seconds, "the open"):
        net.withReadSilenced(net.stores.map(_.storeId).toSet)(record(300.millis).failed)
      found <- registered()
    yield
      e shouldBe an [IOException]
      e should not be a [ClusterStateMissing]
      e.getMessage should include (Cluster)
      found should be ((false, false))

  atest("a state index that cannot be read is not taken for a missing one"):
    for
      index <- newIndex(IndexName)
      _ <- waitForTransactionsToComplete()
      without <- within(10.seconds, "the open"):
        net.withObjectReadsSilenced(Set(index.root.id))(record(300.millis).failed)
      foundWithout <- registered()
      _ <- record()
      _ <- waitForTransactionsToComplete()
      withRecord <- within(10.seconds, "the open"):
        net.withObjectReadsSilenced(Set(index.root.id))(record(300.millis).failed)
    yield
      without shouldBe an [IOException]
      foundWithout should be ((true, false))
      withRecord shouldBe an [IOException]
      withRecord should not be a [ClusterStateMissing]

  atest("a call that has timed out creates nothing afterwards"):
    // The registry answers, and proves the record absent, only once the call has failed
    net.observeRead = _ =>
      net.observeRead = _ => ()
      Thread.sleep(400)
    for
      e <- record(300.millis).failed
      // Long enough for what the call left running to have created both, which takes milliseconds
      _ <- client.after(500.millis)
      found <- registered()
    yield
      e shouldBe an [IOException]
      found should be ((false, false))

  atest("reads, claims and heartbeats of an unreachable record fail in time"):
    for
      _ <- record()
      r <- record(300.millis)
      _ <- waitForTransactionsToComplete()
      failures <- within(10.seconds, "the calls"):
        net.withObjectReadsSilenced(Set(r.pointer.id)):
          Future.sequence(List(r.read().failed, r.claim(1, "node-a").failed, r.heartbeat(0, 1).failed))
      state <- r.read()
    yield
      all (failures) shouldBe an [IOException]
      all (failures.map(_.getMessage)) should include (Cluster)
      state should be (TermState(0, "", 0, 0))

  atest("a call's own limit is shorter than the node's, and never longer"):
    for
      r <- record()
      short <- record(300.millis)
      _ <- waitForTransactionsToComplete()
      failures <- within(10.seconds, "the calls"):
        net.withObjectReadsSilenced(Set(r.pointer.id)):
          Future.sequence(List(r.read(300.millis).failed, r.claim(1, "node-a", 300.millis).failed,
            r.heartbeat(0, 1, 300.millis).failed, short.read(60.seconds).failed))
      state <- r.read()
    yield
      all (failures) shouldBe an [IOException]
      all (failures.map(_.getMessage)) should include ("300 milliseconds")
      state should be (TermState(0, "", 0, 0))

  test("the registry names are the documented ones"):
    stateIndexName(Cluster) should be (IndexName)
    RegistryNamespace should not be AspenIndex.RegistryNamespace
