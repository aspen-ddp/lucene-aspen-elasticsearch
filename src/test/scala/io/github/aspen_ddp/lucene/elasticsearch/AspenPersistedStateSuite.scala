package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectReader}
import io.github.aspen_ddp.aspen.common.network.TxPrepare
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexConfig, WriterFenced}
import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.eventually
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, SegmentInfos}
import org.apache.lucene.store.{FilterDirectory, IOContext, IndexInput}
import org.elasticsearch.ExceptionsHelper
import org.elasticsearch.TransportVersion
import org.elasticsearch.action.support.PlainActionFuture
import org.elasticsearch.cluster.block.ClusterBlock
import org.elasticsearch.cluster.coordination.CoordinationMetadata.VotingConfiguration
import org.elasticsearch.cluster.coordination.{ApplyCommitRequest, CoordinationMetadata, CoordinationState,
  CoordinationStateRejectedException, PublishRequest, StartJoinRequest}
import org.elasticsearch.cluster.metadata.{IndexMetadata, Metadata, ProjectId}
import org.elasticsearch.cluster.node.{DiscoveryNode, DiscoveryNodeRole, DiscoveryNodes, VersionInformation}
import org.elasticsearch.cluster.version.CompatibilityVersions
import org.elasticsearch.cluster.{ClusterModule, ClusterName, ClusterState, NamedDiff}
import org.elasticsearch.common.UUIDs
import org.elasticsearch.common.io.stream.StreamOutput
import org.elasticsearch.common.logging.Loggers
import org.elasticsearch.common.settings.{ClusterSettings, Settings}
import org.elasticsearch.common.transport.TransportAddress
import org.elasticsearch.core.IOUtils
import org.elasticsearch.env.{BuildVersion, NodeMetadata}
import org.elasticsearch.gateway.{CorruptStateException, GatewayService, PersistedClusterStateService}
import org.elasticsearch.index.IndexVersion
import org.elasticsearch.threadpool.TestThreadPool
import org.elasticsearch.xcontent.{NamedXContentRegistry, ToXContent}

import java.io.IOException
import java.net.InetAddress
import java.nio.file.{Files, NoSuchFileException, Path}
import java.util.concurrent.{CountDownLatch, ExecutorService, Executors, TimeUnit}
import java.util.function.UnaryOperator
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** `AspenPersistedState`, with `AspenStateTenure` and `AspenClusterStateService`. The tests take the coordinator's
  * place: they elect nodes and publish states, on threads of their own, as those calls block
  */
class AspenPersistedStateSuite extends AspenElasticsearchSuite:
  private val Cluster = "cluster-a"
  private val Hangs = "(hung)"

  /** Transactions that these tests keep from the stores are given up soon after 1 s, not after 22 s */
  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    if name.contains(Hangs) then
      TestNetwork.HostOptions(transactionHorizon = 1.second, driveHeartbeat = Some(50.millis))
    else
      testHostOptions

  // The failures these tests cause
  List(classOf[AspenStateTenure], classOf[AspenClusterStateService], classOf[PersistedClusterStateService]).foreach:
    c => Loggers.setLevel(LogManager.getLogger(c), Level.OFF)

  private var threads: TestThreadPool = scala.compiletime.uninitialized
  private var plugin: ExecutorService = scala.compiletime.uninitialized
  private var record: AspenTermRecord = scala.compiletime.uninitialized

  override def subFixtureSetup(): Unit =
    threads = new TestThreadPool("aspen-persisted-state")
    plugin = Executors.newCachedThreadPool: r =>
      val t = new Thread(r, "plugin-pool")
      t.setDaemon(true)
      t

  override def subFixtureTeardown(): Unit =
    net.dropTxMessage = _ => false
    threads.close()
    plugin.shutdownNow()

  private def await[T](f: Future[T]): T = Await.result(f, 60.seconds)

  private def aspenNode(): AspenNode =
    AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 256 * 1024), DirectoryOptions())(
      using executionContext)

  /** Runs `body` with the cluster's term record open, off the thread that Aspen runs on */
  private def stest(name: String)(body: => org.scalatest.Assertion): Unit =
    atest(name):
      blockingly:
        record = await(AspenTermRecord.openOrCreate(aspenNode(), Cluster))
        body

  private def discoveryNode(id: String, role: DiscoveryNodeRole = DiscoveryNodeRole.MASTER_ROLE): DiscoveryNode =
    new DiscoveryNode(id, id, new TransportAddress(InetAddress.getLoopbackAddress, 9300 + id.head), java.util.Map.of(),
      java.util.Set.of(role), VersionInformation.CURRENT)

  private val registry = new NamedXContentRegistry(ClusterModule.getNamedXWriteables)

  private def clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)

  private def newService(id: String, paths: Path*): AspenClusterStateService =
    AspenClusterStateService(paths.toArray, id, registry, clusterSettings, () => 0L,
      new CompatibilityVersions(TransportVersion.current(), java.util.Map.of()))

  /** One start of a node: it knows nothing of what an earlier one knew */
  private class Node(val id: String, upgrade: UnaryOperator[Metadata] = m => m,
                     records: () => Future[AspenTermRecord] = () => Future.successful(record),
                     loadLimit: FiniteDuration = 30.seconds, writeLimit: FiniteDuration = 20.seconds):
    val self: DiscoveryNode = discoveryNode(id)
    val service: AspenClusterStateService = newService(id)
    val state: AspenPersistedState = AspenPersistedState(records, service, upgrade,
      service.initialState(new ClusterName(Cluster), self), threads, loadLimit, writeLimit)(
      using ExecutionContext.fromExecutorService(plugin))

    def load(term: Long): ClusterState =
      val answer = new PlainActionFuture[ClusterState]
      state.getLatestStoredState(term, answer)
      try answer.get(20, TimeUnit.SECONDS)
      catch
        case e: java.util.concurrent.ExecutionException => throw e.getCause
        case _: java.util.concurrent.TimeoutException => fail("the load was never answered")

    /** Wins an election: a term, then the state to go on from */
    def elect(): ClusterState =
      val term = await(record.claim(state.getCurrentTerm + 1, id))
      state.setCurrentTerm(term)
      Option(load(term)).getOrElse(state.getLastAcceptedState)

    /** The next state of this node as the master, after `from` */
    def next(from: ClusterState = state.getLastAcceptedState)(change: Metadata.Builder => Any = _ => ()): ClusterState =
      val term = state.getCurrentTerm
      val metadata = Metadata.builder(from.metadata).coordinationMetadata(
        CoordinationMetadata.builder(from.coordinationMetadata).term(term)
          .lastAcceptedConfiguration(VotingConfiguration.of(self)).build())
      change(metadata)
      ClusterState.builder(from).version(from.version + 1).metadata(metadata)
        .nodes(DiscoveryNodes.builder(from.nodes).masterNodeId(id)).build()

    def publish(change: Metadata.Builder => Any = _ => ()): ClusterState =
      publishFrom(state.getLastAcceptedState)(change)

    def publishFrom(from: ClusterState)(change: Metadata.Builder => Any = _ => ()): ClusterState =
      val s = next(from)(change)
      state.setLastAcceptedState(s)
      s

    def failsToPublish(change: Metadata.Builder => Any = _ => ()): Exception =
      val before = state.getLastAcceptedState
      val e = intercept[ClusterStateNotWritten](publish(change))
      state.getLastAcceptedState should be theSameInstanceAs before
      // Elasticsearch ends the process on an Error, even as a cause
      ExceptionsHelper.maybeError(e).isPresent should be (false)
      e

  private def index(name: String): IndexMetadata.Builder =
    IndexMetadata.builder(name).settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED,
      IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, UUIDs.randomBase64UUID())
      .put("index.number_of_shards", 1).put("index.number_of_replicas", 0))

  private def add(name: String)(m: Metadata.Builder): Unit = m.put(index(name))

  private def indices(m: Metadata): Set[String] = m.getProject(ProjectId.DEFAULT).indices().keySet().asScala.toSet

  private def indices(s: ClusterState): Set[String] = indices(s.metadata)

  private def withDirectory[T](body: AspenDirectory => T): T =
    val i = await(AspenIndex.open(client, record.stateIndexName)(using executionContext))
    val d = AspenDirectory.open(i)(using executionContext)
    try body(d) finally d.close()

  /** What a reader on another node finds in Aspen now: the version and the indices */
  private def stored(): (Long, Set[String]) =
    withDirectory: d =>
      Using.resource(DirectoryReader.open(d)): r =>
        val s = newService("reader").loadOnDiskState(Path.of("reader"), r)
        (s.lastAcceptedVersion, indices(s.metadata))

  private def segments(): Set[String] =
    withDirectory(d => SegmentInfos.readLatestCommit(d).asScala.map(_.info.name).toSet)

  /** Commits the stored state again with other user data, as a node of another version, or a damaged one */
  private def rewriteUserData(change: Map[String, String] => Map[String, String]): Unit =
    withDirectory: d =>
      d.setLockToken(await(record.claim(1, "test")))
      val w = new IndexWriter(d, new IndexWriterConfig().setOpenMode(IndexWriterConfig.OpenMode.APPEND))
      w.setLiveCommitData(change(SegmentInfos.readLatestCommit(d).getUserData.asScala.toMap).asJava.entrySet)
      w.close()

  /** From the client's `n`th transaction on (from 0), keeps all of them from the stores until `letNew`, which lets
    * through all but those kept until then
    */
  private final class Hang(n: Int = 0):
    private var seen = Vector.empty[TransactionId]
    private var open = false
    net.dropTxMessage = m => synchronized:
      m match
        case p: TxPrepare if p.fromClient && !open && !seen.contains(p.transactionId) => seen :+= p.transactionId
        case _ => ()
      seen.indexOf(m.transactionId) >= n
    def kept: Int = synchronized(seen.size - n)
    def letNew(): Unit = synchronized { open = true }

  /** Waits for the transactions under way, on the thread that Aspen runs on */
  private def settle(): Unit =
    await(Future.unit.flatMap(_ => waitForTransactionsToComplete())(using executionContext))

  // ---- A term's first write, and the rest ----

  stest("a new cluster starts from the node's initial state, with a cluster UUID, and is stored at its first write"):
    val a = Node("a")
    val from = a.elect()
    from should be theSameInstanceAs a.state.getLastAcceptedState
    from.metadata.clusterUUID should not be Metadata.UNKNOWN_CLUSTER_UUID
    a.publish(add("one"))
    stored() should be ((1, Set("one")))

  stest("a node with another ID and nothing local recovers the whole state, for a new voter"):
    val a = Node("a")
    a.elect()
    a.publish(add("one"))
    a.state.markLastAcceptedStateAsCommitted()
    val last = a.publish: m =>
      add("two")(m)
      m.persistentSettings(Settings.builder().put("cluster.max_shards_per_node", 7).build())
    val b = Node("b")
    val found = b.elect()
    found.version should be (last.version)
    found.term should be (last.term)
    found.metadata.clusterUUID should be (last.metadata.clusterUUID)
    found.metadata.clusterUUIDCommitted should be (true)
    indices(found) should be (Set("one", "two"))
    found.metadata.persistentSettings should be (last.metadata.persistentSettings)
    // Prepared as at a node's start
    found.blocks.hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK) should be (true)
    found.nodes.getLocalNode should be (b.self)
    found.nodes.getMasterNodeId should be (null)
    // The voter stored is a, which may be gone
    found.getLastCommittedConfiguration should be (b.state.getLastAcceptedState.getLastCommittedConfiguration)
    found.getLastAcceptedConfiguration should be (VotingConfiguration.of(b.self))
    // The load alone accepts nothing
    b.state.getLastAcceptedState.term should be (0)

  stest("a term's first write is full and later ones are incremental"):
    val a = Node("a")
    a.elect()
    a.publish(m => (1 to 5).foreach(i => add(s"index-$i")(m)))
    val first = segments()
    a.publish(add("more"))
    val second = segments()
    first.subsetOf(second) should be (true)
    second.size should be > first.size
    // The same node again, which has the state in memory
    a.elect() should be theSameInstanceAs a.state.getLastAcceptedState
    a.publish(add("again"))
    segments().intersect(second) should be (empty)
    stored() should be ((3, (1 to 5).map(i => s"index-$i").toSet ++ Set("more", "again")))

  stest("a reader sees the old state until the new one is stored, wherever the write stops (hung)"):
    // Each round stops the write at a later transaction, until one completes
    def round(n: Int): Int =
      val a = Node(s"a-$n", writeLimit = 400.millis)
      val from = a.elect()
      a.publishFrom(from)(add(s"base-$n"))
      val before = stored()
      val hang = Hang(n)
      val done =
        try
          a.publish(add(s"new-$n"))
          true
        catch case _: ClusterStateNotWritten => false
      hang.letNew()
      if done then
        stored()._2 should contain (s"new-$n")
        n
      else
        stored() should be (before)
        // The next master finds the same, and ends the writer that hangs
        val b = Node(s"b-$n")
        val found = b.elect()
        (found.version, indices(found)) should be (before)
        b.publishFrom(found)()
        round(n + 1)
    round(0) should be >= 2

  // ---- One writer ----

  stest("a new master takes the lock before it reads: it finds the last state, and the old one can write no more"):
    val a = Node("a")
    a.elect()
    a.publish(add("one"))
    // Durable, though nobody else has heard of it
    a.publish(add("two"))
    val b = Node("b")
    val found = b.elect()
    indices(found) should be (Set("one", "two"))
    a.failsToPublish(add("late"))
    b.publishFrom(found)(add("three"))
    a.failsToPublish(add("later"))
    stored() should be ((3, Set("one", "two", "three")))

  stest("an old master's write between the new one's load and its first write fails"):
    val a = Node("a")
    a.elect()
    a.publish(add("one"))
    val b = Node("b")
    val found = b.elect()
    a.failsToPublish(add("late"))
    stored() should be ((1, Set("one")))
    b.publishFrom(found)()
    stored() should be ((2, Set("one")))

  stest("a lower term, and one whose lock is held, are refused at once"):
    val a = Node("a")
    a.elect()
    val b = Node("b")
    b.elect()
    a.failsToPublish()
    val old = Node("old")
    old.state.setCurrentTerm(1)
    val held = Node("held")
    held.state.setCurrentTerm(2)
    val start = System.nanoTime
    an [IOException] should be thrownBy old.load(1)
    an [IOException] should be thrownBy held.load(2)
    (System.nanoTime - start).nanos should be < 10.seconds
    // Nobody took it from b
    b.publish(add("one"))
    stored() should be ((1, Set("one")))

  stest("a term is loaded once, and only the current one"):
    val a = Node("a")
    a.elect()
    for term <- List(1L, 2L) do
      intercept[IOException](a.load(term)).getMessage should include ("loaded already")
    a.publish(add("one"))
    stored()._1 should be (1)

  stest("a follower keeps its state in memory and never asks for Aspen"):
    val a = Node("a")
    a.elect()
    // Its only way to Aspen
    @volatile var asked = false
    val f = Node("f", records = () => { asked = true; Future.successful(record) })
    f.state.setCurrentTerm(1)
    val published = a.publish(add("one"))
    val received = ClusterState.builder(published)
      .nodes(DiscoveryNodes.builder(published.nodes).add(f.self).localNodeId("f")).build()
    f.state.setLastAcceptedState(received)
    f.state.markLastAcceptedStateAsCommitted()
    f.state.getLastAcceptedState.metadata.clusterUUIDCommitted should be (true)
    indices(f.state.getLastAcceptedState) should be (Set("one"))
    asked should be (false)
    stored() should be ((1, Set("one")))

  stest("a master that has not loaded the state of its term accepts nothing"):
    val a = Node("a")
    a.elect()
    a.publish(add("one"))
    a.state.setCurrentTerm(await(record.claim(2, "a")))
    a.failsToPublish(add("two"))
    stored() should be ((1, Set("one")))

  stest("a deposed master writes no more, and starts with a full write once it is elected again"):
    val a = Node("a")
    a.elect()
    a.publish(add("one"))
    val b = Node("b")
    val found = b.elect()
    b.publishFrom(found)(add("two"))
    // As it follows b
    a.state.setCurrentTerm(2)
    a.failsToPublish(add("late"))
    val again = a.elect()
    indices(again) should be (Set("one", "two"))
    val before = segments()
    a.publishFrom(again)(add("three"))
    segments().intersect(before) should be (empty)
    stored() should be ((3, Set("one", "two", "three")))

  stest("a crash between the claim and the first write leaves what was there, a new cluster included"):
    Node("a").elect()
    val b = Node("b")
    b.publishFrom(b.elect())(add("one"))
    Node("c").elect()
    val d = Node("d")
    val found = d.elect()
    indices(found) should be (Set("one"))
    d.publishFrom(found)(add("two"))
    stored() should be ((2, Set("one", "two")))

  stest("a state the last master failed to store, but this node accepted, is gone on from"):
    val a = Node("a")
    a.elect()
    a.publish(add("one"))
    val b = Node("b")
    b.state.setCurrentTerm(1)
    // a's peers get a state while it writes it
    val sent = a.next()(add("two"))
    b.state.setLastAcceptedState(ClusterState.builder(sent)
      .nodes(DiscoveryNodes.builder(sent.nodes).add(b.self).localNodeId("b")).build())
    // The coordinator refuses a version it has seen: from the stored state, no publication would ever start
    b.elect() should be theSameInstanceAs b.state.getLastAcceptedState
    b.publish()
    stored() should be ((3, Set("one", "two")))

  // ---- Failed writes ----

  stest("after a write that failed before its commit, the term writes nothing more, and leaves no part of it"):
    for failure <- List(new IOException("adding"), new AssertionError("asserting")) do
      val a = Node("a")
      val from = a.elect()
      val before = a.publishFrom(from)(m => List("one", "two").foreach(add(_)(m)))
      a.failsToPublish: m =>
        m.getProject(ProjectId.DEFAULT).remove("one")
        m.put(index("two").settings(index("two").build().getSettings))
        m.putCustom("faulty", Custom("faulty", () => throw failure))
      a.failsToPublish(add("three"))
      a.failsToPublish()
      stored() should be ((before.version, Set("one", "two")))
      await(record.read()).term should be (a.state.getCurrentTerm)
    succeed

  stest("a commit of unknown outcome ends the term, and the next master adopts what was stored (hung)"):
    val a = Node("a", writeLimit = 5.seconds)
    a.elect()
    a.publish(add("one"))
    // Its last transaction, the rename, commits, and nobody hears of it: nor can the writer read whether it did
    val hang = Hang(1)
    val e = a.failsToPublish(add("two"))
    e.getMessage should include ("unknown")
    hang.letNew()
    a.failsToPublish(add("three"))
    val found = a.elect()
    // Kept from the stores, so not stored
    indices(found) should be (Set("one"))
    a.publishFrom(found)(add("four"))
    stored() should be ((2, Set("one", "four")))

  stest("a write that commits after it was given up is adopted by the next master, on the same node"):
    val a = Node("a", writeLimit = 1.second)
    a.elect()
    val gate = new CountDownLatch(1)
    val e = a.failsToPublish: m =>
      add("one")(m)
      m.putCustom("gate", Custom("gate", () => gate.await()))
    e.getMessage should include ("unknown")
    withDirectory(DirectoryReader.indexExists(_)) should be (false)
    // It goes on, and commits
    gate.countDown()
    val deadline = 20.seconds.fromNow
    while withDirectory(d => !DirectoryReader.indexExists(d)) do
      deadline.isOverdue() should be (false)
      Thread.sleep(20)
    a.failsToPublish(add("two"))
    val again = a.elect()
    (again.version, indices(again)) should be ((1, Set("one")))

  stest("a write against a hung Aspen fails in time, and does not hold up the next master (hung)"):
    val a = Node("a", writeLimit = 1.second)
    a.elect()
    a.publish(add("one"))
    val hang = Hang()
    val start = System.nanoTime
    a.failsToPublish(add("two"))
    val took = (System.nanoTime - start).nanos
    took should be >= 900.millis
    took should be < 5.seconds
    hang.kept should be > 0
    hang.letNew()
    // The abandoned writer retries what was kept, now that Aspen answers, at the same time as these
    val from = a.elect()
    a.publishFrom(from)(add("three"))
    val b = Node("b")
    b.publishFrom(b.elect())(add("four"))
    Thread.sleep(3000)
    stored()._2 should (be (Set("one", "three", "four")) or be (Set("one", "two", "three", "four")))
    stored()._2 should be (indices(b.state.getLastAcceptedState))

  test("the limits: a write within 20 s, before the check that commits it, all within a publication's 30 s"):
    AspenStateTenure.WriteLimit should be <= 20.seconds
    (AspenStateTenure.WriteLimit + AspenElectionStrategy.CommitCheckLimit) should be < 30.seconds
    AspenStateTenure.options(DirectoryOptions()).ioTimeout should be < AspenStateTenure.WriteLimit

  test("no exception made for Elasticsearch has an Error in it"):
    val hidden = new IOException("outer", new RuntimeException(new AssertionError("inner")))
    val suppressing = new IOException("outer")
    suppressing.addSuppressed(new java.io.IOError(new IOException("closing")))
    for e <- List(hidden, suppressing, new java.io.IOError(new IOException("commit"))) do
      ExceptionsHelper.maybeError(AspenStateTenure.asException("test", e)).isPresent should be (false)
    val plain = new IOException("plain")
    AspenStateTenure.asException("test", plain) should be theSameInstanceAs plain

  // ---- Loads that are refused ----

  private def failsToLoad(node: Node): Exception =
    val term = await(record.claim(1, node.id))
    node.state.setCurrentTerm(term)
    val e = intercept[Exception](node.load(term))
    ExceptionsHelper.maybeError(e).isPresent should be (false)
    // Neither the initial state nor anything else is taken for the cluster's
    node.failsToPublish(add("wrong"))
    e

  private def storeOne(): Unit =
    val a = Node("a")
    a.elect()
    a.publish(add("one"))

  stest("a corrupt index is refused, and left as it is"):
    storeOne()
    withDirectory: d =>
      d.setLockToken(await(record.claim(1, "test")))
      Using.resource(d.obtainLock(AspenDirectory.WriteLock)): _ =>
        val name = d.listAll().filter(_.endsWith(".cfs")).head
        val bytes = Using.resource(d.openInput(name, IOContext.DEFAULT)): in =>
          val b = new Array[Byte](in.length.toInt)
          in.readBytes(b, 0, b.length)
          b
        bytes(bytes.length / 2) = (bytes(bytes.length / 2) ^ 1).toByte
        d.deleteFile(name)
        Using.resource(d.createOutput(name, IOContext.DEFAULT))(_.writeBytes(bytes, bytes.length))
        d.sync(java.util.List.of(name))
    failsToLoad(Node("b")).getClass should be (classOf[ClusterStateDamaged])
    failsToLoad(Node("c")).getClass should be (classOf[ClusterStateDamaged])

  stest("a read that fails while the index is checked is not taken for corruption"):
    storeOne()
    withDirectory: d =>
      d.setLockToken(await(record.claim(1, "test")))
      Using.resource(d.obtainLock(AspenDirectory.WriteLock)): lock =>
        val service = newService("b")
        service.check(d, lock, "whole")
        for suffix <- List(".cfs", ".si", "segments_1") do
          val timeout = new IOException("timed out")
          val failing = new FilterDirectory(d):
            override def openInput(name: String, context: IOContext): IndexInput =
              if name.endsWith(suffix) then throw timeout else super.openInput(name, context)
          intercept[IOException](service.check(failing, lock, "unreadable")) should be theSameInstanceAs timeout
          val missing = new FilterDirectory(d):
            override def openInput(name: String, context: IOContext): IndexInput =
              if name.endsWith(suffix) then throw new NoSuchFileException(name) else super.openInput(name, context)
          a [ClusterStateDamaged] should be thrownBy service.check(missing, lock, "incomplete")
        succeed

  stest("a master that takes over during the check, and deletes files of it, is not taken for corruption"):
    storeOne()
    withDirectory: d =>
      d.setLockToken(await(record.claim(1, "test")))
      Using.resource(d.obtainLock(AspenDirectory.WriteLock)): lock =>
        var deleted = false
        val overtaken = new FilterDirectory(d):
          override def openInput(name: String, context: IOContext): IndexInput =
            if !deleted && name.endsWith(".cfs") then
              val b = Node("b")
              b.publishFrom(b.elect())(add("two"))
              // Sent a moment after the commit
              deleted = eventually(30.seconds)(!withDirectory(_.listAll()).contains(name))
            super.openInput(name, context)
        a [WriterFenced] should be thrownBy newService("a").check(overtaken, lock, "taken over")
        deleted should be (true)
    stored()._2 should be (Set("one", "two"))

  stest("a state written by a newer version is refused, also by a node that has it in memory"):
    val a = Node("a")
    a.elect()
    a.publish(add("one"))
    val newer = BuildVersion.fromVersionId(org.elasticsearch.Version.CURRENT.id + 1000000)
    rewriteUserData(_ + ("node_version" -> newer.toNodeMetadata))
    failsToLoad(Node("b")).getMessage should include ("version")
    failsToLoad(a).getMessage should include ("version")

  stest("a commit without the version that wrote it is refused"):
    storeOne()
    rewriteUserData(_ - "node_version")
    failsToLoad(Node("b")).getClass should be (classOf[CorruptStateException])

  stest("Aspen failing to answer fails the load in time, whether or not there is a state"):
    val limit = 500.millis
    def unreadable(id: String): Exception =
      settle()
      val n = Node(id, loadLimit = limit)
      val term = await(record.claim(1, id))
      n.state.setCurrentTerm(term)
      settle()
      net.readSilencedStores = net.stores.map(_.storeId).toSet
      try intercept[Exception](n.load(term))
      finally net.readSilencedStores = Set()
    unreadable("a").getMessage should include ("timed out")
    storeOne()
    unreadable("b").getMessage should include ("timed out")
    val found = Node("c").elect()
    indices(found) should be (Set("one"))

  stest("no connection to Aspen, now or in time, fails the load"):
    val refused = Node("a", records = () => Future.failed(new IOException("no Aspen")))
    failsToLoad(refused).getMessage should include ("no Aspen")
    val thrown = Node("b", records = () => throw new AssertionError("an Error"))
    failsToLoad(thrown)
    val connection = scala.concurrent.Promise[AspenTermRecord]()
    val late = Node("c", records = () => connection.future, loadLimit = 200.millis)
    failsToLoad(late).getMessage should include ("timed out")
    connection.success(record)
    // What comes too late takes no lock: this one is at the next term
    storeOne()
    stored()._1 should be (1)

  stest("a missing state index is damage, and so is one that lost the state of a cluster this node is in"):
    val a = Node("a")
    a.elect()
    a.publish(add("one"))
    a.state.markLastAcceptedStateAsCommitted()
    await(AspenIndex.delete(client, record.stateIndexName, force = true)(using executionContext))
    failsToLoad(a).getClass should be (classOf[ClusterStateMissing])
    await(AspenIndex.create(client, record.stateIndexName, IndexConfig(poolAllocatorId, poolAllocatorId, 256 * 1024))(
      using executionContext))
    failsToLoad(a).getClass should be (classOf[ClusterStateDamaged])
    // Another cluster's state
    val other = Node("b")
    other.publishFrom(other.elect())(add("other"))
    failsToLoad(a).getClass should be (classOf[ClusterStateDamaged])

  stest("a state of a term that the record has not granted yet is damage"):
    storeOne()
    rewriteUserData(_ + ("current_term" -> "5"))
    failsToLoad(Node("b")).getClass should be (classOf[ClusterStateDamaged])

  stest("the last commit is found though ordinary reads miss it, as they can while some stores have not applied it"):
    def files(d: AspenDirectory): KeyValueObjectState =
      val root = await(d.index.files.rootManager.getRoot())
      await(client.read(root.orootObject.get.asInstanceOf[KeyValueObjectPointer]))
    def newest(stale: KeyValueObjectState): (Long, Long) =
      val i = await(AspenIndex.open(outdated(client, stale), record.stateIndexName)(using executionContext))
      val d = AspenDirectory.open(i, AspenStateTenure.options(DirectoryOptions()))(using executionContext)
      try
        val listed = SegmentInfos.getLastCommitGeneration(d.listAll())
        d.setLockToken(await(record.claim(1, "test")))
        Using.resource(d.obtainLock(AspenDirectory.WriteLock)): _ =>
          val found = AspenClusterStateService.newestCommit(d).fold(-1L)(_.getGeneration)
          // What Lucene goes by from here on
          SegmentInfos.getLastCommitGeneration(d.listAll()) should be (found)
          (listed, found)
      finally d.close()
    val a = Node("a")
    a.elect()
    a.publish(add("one"))
    val old = withDirectory(files)
    a.publish(add("two"))
    newest(old) should be ((1L, 2L))
    // Or it misses the last commit, and not the delete of the one before
    newest(new KeyValueObjectState(old.pointer, old.revision, old.refcount, old.timestamp, old.readTimestamp,
      old.ida, old.minimum, old.maximum, old.left, old.right,
      old.contents.filterNot((k, _) => new String(k.bytes, "UTF-8").startsWith("segments")))) should be ((-1L, 2L))

  /** `client`, whose ordinary reads of one object return `stale`. Its settled reads are as ever */
  private def outdated(client: AspenClient, stale: KeyValueObjectState): AspenClient =
    def wrap[T](target: T, as: Class[T]): T =
      as.cast(java.lang.reflect.Proxy.newProxyInstance(as.getClassLoader, Array[Class[?]](as), (_, method, args) =>
        if method.getName == "read" && args.head == stale.pointer then
          Future.successful(stale)
        else
          val result =
            try method.invoke(target, args*)
            catch case e: java.lang.reflect.InvocationTargetException => throw e.getCause
          if method.getName == "withReadTimeout" then wrap(result.asInstanceOf[ObjectReader], classOf[ObjectReader])
          else result))
    wrap(client, classOf[AspenClient])

  // ---- Preparing what was loaded ----

  stest("unknown settings are archived"):
    val a = Node("a")
    a.elect()
    a.publish(m => m.persistentSettings(Settings.builder().put("gone.setting", "x")
      .put("cluster.max_shards_per_node", 7).build()))
    val found = Node("b").elect().metadata.persistentSettings
    found.get("archived.gone.setting") should be ("x")
    found.get("gone.setting") should be (null)
    found.get("cluster.max_shards_per_node") should be ("7")

  stest("blocks are recovered, from the upgraded metadata"):
    val a = Node("a")
    a.elect()
    a.publish: m =>
      m.put(index("one").settings(Settings.builder().put(index("one").build().getSettings)
        .put(IndexMetadata.SETTING_BLOCKS_WRITE, true)))
    val b = Node("b", upgrade = m => Metadata.builder(m).persistentSettings(
      Settings.builder().put(Metadata.SETTING_READ_ONLY_SETTING.getKey, true).put("upgrade.unknown", 1).build())
      .build())
    val found = b.elect()
    found.blocks.hasGlobalBlock(Metadata.CLUSTER_READ_ONLY_BLOCK) should be (true)
    found.blocks.hasIndexBlock(ProjectId.DEFAULT, "one", IndexMetadata.INDEX_WRITE_BLOCK: ClusterBlock) should be (true)
    // So the upgrade came before the archiving too, as at a node's start
    found.metadata.persistentSettings.get("archived.upgrade.unknown") should be ("1")

  stest("a metadata upgrade that fails, fails the election and writes nothing"):
    storeOne()
    val before = segments()
    val b = Node("b", upgrade = _ => throw new IllegalStateException("the index [one] is too old"))
    failsToLoad(b).getMessage should include ("too old")
    segments() should be (before)
    // It releases the lock and does not stand in the way
    indices(Node("c").elect()) should be (Set("one"))

  // ---- Under Elasticsearch's own coordination rules ----

  /** `node` in Elasticsearch's `CoordinationState`, whose assertions check what it is given */
  private def coordinated(node: Node): CoordinationState =
    new CoordinationState(node.self, node.state, AspenElectionStrategy(() => Future.successful(record), threads)(
      using ExecutionContext.fromExecutorService(plugin)))

  private def win(node: Node, c: CoordinationState): ClusterState =
    val term = await(record.claim(c.getCurrentTerm + 1, node.id))
    c.handleJoin(c.handleStartJoin(new StartJoinRequest(node.self, term)))
    c.electionWon should be (true)
    c.invariant()
    Option(node.load(term)).getOrElse(c.getLastAcceptedState)

  private def publishAndCommit(node: Node, c: CoordinationState, from: ClusterState)(change: Metadata.Builder => Any)
      : ClusterState =
    val response = c.handlePublishRequest(c.handleClientValue(node.next(from)(change)))
    val commit = c.handlePublishResponse(node.self, response)
    commit.isPresent should be (true)
    c.handleCommit(commit.get)
    c.invariant()
    c.getLastAcceptedState

  stest("a fresh node is elected by its own vote alone, starts a cluster, and one that lost everything recovers it"):
    val a = Node("a")
    val ca = coordinated(a)
    val first = publishAndCommit(a, ca, win(a, ca))(add("one"))
    first.metadata.clusterUUIDCommitted should be (true)
    publishAndCommit(a, ca, first)(add("two"))
    val b = Node("b")
    val cb = coordinated(b)
    val found = win(b, cb)
    val taken = publishAndCommit(b, cb, found)(add("three"))
    taken.metadata.clusterUUID should be (first.metadata.clusterUUID)
    taken.getLastCommittedConfiguration should be (VotingConfiguration.of(b.self))
    stored() should be ((3, Set("one", "two", "three")))

  stest("a fresh node joins a cluster and follows it, in spite of its own voting configuration and cluster UUID"):
    val a = Node("a")
    val ca = coordinated(a)
    val from = win(a, ca)
    val f = Node("f")
    val cf = coordinated(f)
    val own = f.state.getLastAcceptedState.metadata.clusterUUID
    // Its join is accepted, but its vote is not needed
    ca.handleJoin(cf.handleStartJoin(new StartJoinRequest(a.self, 1))) should be (true)
    val request = ca.handleClientValue(a.next(from)(add("one")))
    val commit: ApplyCommitRequest = ca.handlePublishResponse(a.self, ca.handlePublishRequest(request)).get
    val sent = request.getAcceptedState
    cf.handlePublishRequest(new PublishRequest(ClusterState.builder(sent)
      .nodes(DiscoveryNodes.builder(sent.nodes).add(f.self).localNodeId("f")).build()))
    cf.handleCommit(commit)
    ca.handleCommit(commit)
    val following = cf.getLastAcceptedState
    following.metadata.clusterUUID should be (ca.getLastAcceptedState.metadata.clusterUUID)
    following.metadata.clusterUUID should not be own
    following.getLastCommittedConfiguration should be (VotingConfiguration.of(a.self))
    // Then it takes over. The master's last write marked the state committed, at the same version
    val next = publishAndCommit(f, cf, win(f, cf))(add("two"))
    next.getLastCommittedConfiguration should be (VotingConfiguration.of(f.self))
    stored() should be ((2, Set("one", "two")))
    a.state.setCurrentTerm(2)
    a.failsToPublish().getMessage should include ("has not loaded")

  /** `to` accepts what `from`, the master, publishes. `from` itself does not store it, as if its write had failed */
  private def acceptUnstored(from: Node, cf: CoordinationState, to: Node, ct: CoordinationState, state: ClusterState)
      : Unit =
    ct.handleStartJoin(new StartJoinRequest(from.self, cf.getCurrentTerm))
    val sent = cf.handleClientValue(state).getAcceptedState
    ct.handlePublishRequest(new PublishRequest(ClusterState.builder(sent)
      .nodes(DiscoveryNodes.builder(sent.nodes).add(to.self).localNodeId(to.id)).build()))

  stest("a node behind the stored state in term but not in version is elected, and publishes above its own version"):
    val List(a, b, c, d) = List("a", "b", "c", "d").map(Node(_)): @unchecked
    val List(ca, cb, cc, cd) = List(a, b, c, d).map(coordinated): @unchecked
    // As term/version, 1/1 is stored, b alone accepts 1/2, and d alone 2/3
    val first = publishAndCommit(a, ca, win(a, ca))(add("one"))
    acceptUnstored(a, ca, b, cb, a.next(first)(add("lost-a")))
    acceptUnstored(b, cb, d, cd, b.next(win(b, cb))(add("lost-b")))
    // 3/2 is stored, by a node that knows of neither
    publishAndCommit(c, cc, win(c, cc))(add("two"))
    stored() should be ((2, Set("one", "two")))
    (cd.getLastAcceptedTerm, cd.getLastAcceptedVersion) should be ((2, 3))
    val taken = publishAndCommit(d, cd, win(d, cd))(add("three"))
    (taken.term, taken.version) should be ((4, 4))
    stored() should be ((4, Set("one", "two", "three")))
    // What it stored is the newest for the next master, and for itself
    val e = Node("e")
    val ce = coordinated(e)
    val last = publishAndCommit(e, ce, win(e, ce))(add("four"))
    (last.term, last.version) should be ((5, 5))
    val again = publishAndCommit(d, cd, win(d, cd))(add("five"))
    (again.term, again.version) should be ((6, 6))
    stored() should be ((6, Set("one", "two", "three", "four", "five")))

  test("without a voting configuration no join is accepted, which is why the initial state has one"):
    val self = discoveryNode("a")
    val empty = newService("a").prepare(new ClusterName(Cluster), 0, Metadata.EMPTY_METADATA, self)
    val c = new CoordinationState(self, new org.elasticsearch.cluster.coordination.InMemoryPersistedState(0, empty),
      AspenElectionStrategy(() => Future.failed(new IOException("not used")), ManualThreadPool())(
        using executionContext))
    val join = c.handleStartJoin(new StartJoinRequest(self, 1))
    a [CoordinationStateRejectedException] should be thrownBy c.handleJoin(join)

  test("a node that cannot be master has no voting configuration and no cluster UUID"):
    val s = newService("d").initialState(new ClusterName(Cluster), discoveryNode("d", DiscoveryNodeRole.DATA_ROLE))
    s.getLastAcceptedConfiguration.isEmpty should be (true)
    s.metadata.clusterUUID should be (Metadata.UNKNOWN_CLUSTER_UUID)

  // ---- The node's data paths ----

  stest("the node keeps its ID in every data path, and nothing else is written there"):
    val dirs = List.fill(2)(Files.createTempDirectory("aspen-persisted-state"))
    try
      val self = discoveryNode("a")
      val service = newService("a", dirs*)
      val state = AspenPersistedState.start(() => Future.successful(record), service, m => m,
        new ClusterName(Cluster), self, threads)(using ExecutionContext.fromExecutorService(plugin))
      val initial = state.getLastAcceptedState
      val term = await(record.claim(1, "a"))
      state.setCurrentTerm(term)
      val answer = new PlainActionFuture[ClusterState]
      state.getLatestStoredState(term, answer)
      answer.get(60, TimeUnit.SECONDS)
      state.setLastAcceptedState(ClusterState.builder(initial).version(1).metadata(Metadata.builder(initial.metadata)
        .coordinationMetadata(CoordinationMetadata.builder().term(term).build()))
        .nodes(DiscoveryNodes.builder(initial.nodes).masterNodeId("a")).build())
      // Two paths, and one state
      stored()._1 should be (1)
      for dir <- dirs do
        val found = NodeMetadata.FORMAT.loadLatestState(LogManager.getLogger("test"), NamedXContentRegistry.EMPTY, dir)
        found.nodeId should be ("a")
        found.nodeVersion should be (BuildVersion.current())
        Using.resource(Files.walk(dir))(_.filter(Files.isRegularFile(_)).count()) should be (1)
      an [UnsupportedOperationException] should be thrownBy service.createWriter()
      // A coordinating-only node has no data path
      newService("c").writeNodeMetadata(initial)
      succeed
    finally IOUtils.rm(dirs*)

  // ---- Threads ----

  stest("a load runs off the caller's thread and answers on the generic pool, in the caller's thread context"):
    val a = Node("a", records = () =>
      Thread.currentThread.getName should include ("plugin-pool")
      Thread.sleep(100)
      Future.successful(record))
    a.state.setCurrentTerm(await(record.claim(1, "a")))
    val done = scala.concurrent.Promise[(String, Boolean)]()
    val context = threads.getThreadContext
    Using.resource(context.newStoredContext()): _ =>
      context.markAsSystemContext()
      a.state.getLatestStoredState(1, org.elasticsearch.action.ActionListener.wrap(
        _ => done.success((Thread.currentThread.getName, context.isSystemContext)), e => done.failure(e)))
    done.isCompleted should be (false)
    val (thread, system) = await(done.future)
    thread should include ("[generic]")
    system should be (true)

  /** Metadata that runs `onWrite` when it is written */
  private final class Custom(name: String, onWrite: () => Unit) extends Metadata.ClusterCustom:
    override def context(): java.util.EnumSet[Metadata.XContentContext] = Metadata.ALL_CONTEXTS
    override def getWriteableName: String = name
    override def getMinimalSupportedVersion: TransportVersion = TransportVersion.current()
    override def writeTo(out: StreamOutput): Unit = throw new UnsupportedOperationException
    override def diff(previous: Metadata.ClusterCustom): NamedDiff[Metadata.ClusterCustom] =
      throw new UnsupportedOperationException
    override def toXContentChunked(params: ToXContent.Params): java.util.Iterator[? <: ToXContent] =
      java.util.List.of[ToXContent]((builder, _) => { onWrite(); builder }).iterator
