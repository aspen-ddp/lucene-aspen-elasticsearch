package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.common.network.TxPrepare
import io.github.aspen_ddp.lucene.{DirectoryOptions, IndexConfig}
import org.apache.logging.log4j.{Level, LogManager}
import org.elasticsearch.action.ActionListener
import org.elasticsearch.cluster.coordination.CoordinationMetadata.{VotingConfigExclusion, VotingConfiguration}
import org.elasticsearch.cluster.coordination.CoordinationState.VoteCollection
import org.elasticsearch.cluster.coordination.stateless.{AtomicRegisterPreVoteCollector, Heartbeat,
  StoreHeartbeatService}
import org.elasticsearch.cluster.coordination.{CoordinationMetadata, CoordinationStateRejectedException,
  StartJoinRequest}
import org.elasticsearch.cluster.metadata.Metadata
import org.elasticsearch.cluster.node.{DiscoveryNode, DiscoveryNodeRole, VersionInformation}
import org.elasticsearch.cluster.{ClusterName, ClusterState}
import org.elasticsearch.common.logging.Loggers
import org.elasticsearch.common.transport.TransportAddress
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException
import org.elasticsearch.core.TimeValue
import org.elasticsearch.threadpool.TestThreadPool

import java.io.IOException
import java.net.InetAddress
import java.util.OptionalLong
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Random, Success, Try}

/** `AspenElectionStrategy` and `AspenHeartbeatStore`. Elasticsearch's time is a `ManualThreadPool`'s, moved by the
  * tests; the in-memory Aspen system runs in real time beside it, on the same thread
  */
class AspenElectionSuite extends AspenElasticsearchSuite:
  private given ExecutionContext = executionContext

  private val LostHeartbeat = "a heartbeat attempt that hangs is overlapped, and does no harm when it arrives late"

  /** Ends the transaction that test loses for good soon after it, not after 22 s */
  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    if name == LostHeartbeat then
      TestNetwork.HostOptions(transactionHorizon = 1.second, driveHeartbeat = Some(50.millis))
    else
      testHostOptions

  private val Frequency = 15.seconds

  private var pool: ManualThreadPool = scala.compiletime.uninitialized

  // It warns of every unreadable term, which the outages here are full of
  Loggers.setLevel(LogManager.getLogger(classOf[AspenHeartbeatStore]), Level.OFF)

  override def subFixtureSetup(): Unit =
    pool = ManualThreadPool()

  private lazy val nodeA = discoveryNode("node-a")
  private lazy val nodeB = discoveryNode("node-b")

  private def discoveryNode(id: String): DiscoveryNode =
    new DiscoveryNode(id, id, new TransportAddress(InetAddress.getLoopbackAddress, 9300), java.util.Map.of(),
      java.util.Set.of(DiscoveryNodeRole.MASTER_ROLE), VersionInformation.CURRENT)

  private def openRecord(cluster: String = "cluster-a"): Future[AspenTermRecord] =
    AspenTermRecord.openOrCreate(AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096),
      DirectoryOptions()), cluster)

  private def strategy(record: () => Future[AspenTermRecord]): AspenElectionStrategy =
    AspenElectionStrategy(record, pool)

  private def heartbeats(record: () => Future[AspenTermRecord]): AspenHeartbeatStore =
    AspenHeartbeatStore(record, Frequency, pool)

  /** A record whose first `failures` requests fail, counting them all */
  private final class Flaky(record: AspenTermRecord, failures: Int, error: => Throwable = new IOException("no Aspen"))
    extends (() => Future[AspenTermRecord]):
    var requests = 0

    def apply(): Future[AspenTermRecord] =
      requests += 1
      if requests <= failures then Future.failed(error) else Future.successful(record)

  /** Records how a listener completes, and that it does so once */
  private final class Answer[T] extends ActionListener[T]:
    var completions = List.empty[Try[T]]
    override def onResponse(value: T): Unit = completions ::= Success(value)
    override def onFailure(e: Exception): Unit = completions ::= Failure(e)

    def result: Try[T] =
      completions should have size 1
      completions.head

    def failure: Throwable = result.failed.get

  private def start[T](call: ActionListener[T] => Unit): Answer[T] =
    val answer = Answer[T]()
    call(answer)
    // Never on the calling thread
    answer.completions should be (empty)
    answer

  /** Runs Elasticsearch's due tasks, and Aspen, until `done`, without moving Elasticsearch's time */
  private def runUntil(done: => Boolean): Future[Unit] =
    val limit = 20.seconds.fromNow
    def step(): Future[Unit] =
      pool.runDue()
      if done then
        Future.unit
      else if limit.isOverdue() then
        Future.failed(new AssertionError("the condition was not met in time"))
      else
        client.after(1.milli).flatMap(_ => step())
    step()

  private def answered[T](call: ActionListener[T] => Unit): Future[Answer[T]] =
    val answer = start(call)
    runUntil(answer.completions.nonEmpty).map(_ => answer)

  /** Lets the calls under way finish, unless they hang. Everything runs in turn on one thread, so a call to another
    * record that is started after them ends after them. Repeated, as each may start another
    */
  private def settle(): Future[Unit] =
    openRecord("cluster-b").flatMap: other =>
      (1 to 4).foldLeft(Future.unit): (before, _) =>
        before.flatMap: _ =>
          pool.runDue()
          other.heartbeat(0, 1).map(_ => pool.runDue())

  /** Moves Elasticsearch's time on by `time`, a second at a time, letting calls finish before each */
  private def advance(time: FiniteDuration): Future[Unit] =
    settle().flatMap: _ =>
      if time <= Duration.Zero then
        Future.unit
      else
        val step = time.min(1.second)
        pool.advanceTo(pool.relativeTimeInMillis() + step.toMillis)
        advance(time - step)

  private def votes(nodes: DiscoveryNode*): VoteCollection =
    val v = new VoteCollection
    nodes.foreach(v.addVote)
    v

  // ---- Elections ----

  atest("an election is held at the term granted, whatever term was proposed"):
    for
      r <- openRecord()
      s = strategy(() => Future.successful(r))
      first <- answered[StartJoinRequest](s.onNewElection(nodeA, 1, _))
      ahead <- answered[StartJoinRequest](s.onNewElection(nodeB, 10, _))
      behind <- answered[StartJoinRequest](s.onNewElection(nodeA, 2, _))
      state <- r.read()
    yield
      List(first, ahead, behind).map(_.result.get.getTerm) should be (List(1, 10, 11))
      List(first, ahead, behind).map(_.result.get.getMasterCandidateNode) should be (List(nodeA, nodeB, nodeA))
      state should be (TermState(11, "node-a", 0, 0))

  atest("no term is used twice: not by racing candidates, nor by a node that restarted and forgot its votes"):
    val random = Random(1)
    for
      r <- openRecord()
      elections <- Future.traverse((1 to 20).toList): i =>
        // A new strategy, as after a restart, whose node proposes from term 0 or from anywhere
        val s = strategy(() => Future.successful(r))
        answered[StartJoinRequest](s.onNewElection(if i % 2 == 0 then nodeA else nodeB, random.between(1L, 8L), _))
      state <- r.read()
    yield
      val terms = elections.map(_.result.get.getTerm)
      terms.distinct should have size 20
      state.term should be (terms.max)
      state.owner should be (elections.maxBy(_.result.get.getTerm).result.get.getMasterCandidateNode.getId)

  atest("no election is held when the claim fails, whatever term was proposed"):
    for
      r <- openRecord()
      _ <- r.claim(Long.MaxValue, "node-b")
      exhausted <- answered[StartJoinRequest](strategy(() => Future.successful(r)).onNewElection(nodeA, 1, _))
      flaky = Flaky(r, failures = 2)
      s = strategy(flaky)
      refused <- Future.traverse(List(1L, Long.MaxValue))(t => answered[StartJoinRequest](s.onNewElection(nodeA, t, _)))
      // The next call asks again
      _ <- answered[Void](s.beforeCommit(Long.MaxValue, 1, _)).map(_.result.get)
    yield
      exhausted.failure shouldBe an [IOException]
      all (refused.map(_.failure)) shouldBe an [IOException]
      flaky.requests should be (3)

  test("the elected node's own vote is needed and enough, whatever the voting configurations"):
    val s = strategy(() => Future.failed(new IOException("not used")))
    val configurations = List(VotingConfiguration.EMPTY_CONFIG, VotingConfiguration.of(nodeA),
      VotingConfiguration.of(nodeB), new VotingConfiguration(java.util.Set.of("gone-1", "gone-2", "gone-3")))
    for
      committed <- configurations
      accepted <- configurations
    do
      s.isElectionQuorum(nodeA, 1, 0, 0, committed, accepted, votes(nodeA)) should be (true)
      s.isElectionQuorum(nodeA, 1, 0, 0, committed, accepted, votes(nodeB)) should be (false)
      s.isPublishQuorum(votes(nodeA), committed, VotingConfiguration.of(nodeA)) should be (true)
      s.isPublishQuorum(votes(nodeB), committed, VotingConfiguration.of(nodeA)) should be (false)
      s.isInvalidReconfiguration(ClusterState.EMPTY_STATE, accepted, committed) should be (false)
    // Both accepted it, but a quorum of two would not need the master
    s.isPublishQuorum(votes(nodeA, nodeB), VotingConfiguration.of(nodeA), VotingConfiguration.of(nodeA, nodeB)) should
      be (false)

  test("a voting exclusion does not keep a node from being elected"):
    val state = ClusterState.builder(new ClusterName("cluster-a")).metadata(Metadata.builder().coordinationMetadata(
      CoordinationMetadata.builder().addVotingConfigExclusion(new VotingConfigExclusion(nodeA)).build())).build()
    strategy(() => Future.failed(new IOException("not used"))).nodeMayWinElection(state, nodeA).mayWin should be (true)

  // ---- The check before a commit ----

  atest("a state is committed only while the record holds its term"):
    for
      r <- openRecord()
      s = strategy(() => Future.successful(r))
      _ <- r.claim(3, "node-a")
      current <- answered[Void](s.beforeCommit(3, 7, _))
      _ <- r.claim(4, "node-b")
      deposed <- answered[Void](s.beforeCommit(3, 8, _))
    yield
      current.result should be (Success(null))
      deposed.failure shouldBe a [CoordinationStateRejectedException]

  atest("a state is not committed when the record cannot be read, and the check ends within the publication's time"):
    for
      r <- openRecord()
      _ <- r.claim(3, "node-a")
      _ <- waitForTransactionsToComplete()
      s = strategy(() => Future.successful(r))
      check = start[Void](s.beforeCommit(3, 7, _))
      _ <- net.withObjectReadsSilenced(Set(r.pointer.id)):
        advance(10.seconds)
    yield
      check.failure shouldBe an [Exception]

  // ---- Threads and failures ----

  atest("no call blocks while Aspen hangs, each ends once, and a connection that comes later is not used"):
    val connection = Promise[AspenTermRecord]()
    val s = strategy(() => connection.future)
    val h = heartbeats(() => connection.future)
    val election = start[StartJoinRequest](s.onNewElection(nodeA, 1, _))
    val others = List(start[Void](s.beforeCommit(1, 1, _)), start[Void](h.writeHeartbeat(new Heartbeat(1, 1), _)),
      start[Heartbeat](h.readLatestHeartbeat))
    val term = start[OptionalLong](h.currentTerm)
    for
      _ <- advance(1.second)
      _ = all ((election :: others).map(_.completions)) should be (empty)
      _ <- advance(31.seconds)
      r <- openRecord()
      _ = connection.success(r)
      _ <- advance(5.seconds)
      state <- r.read()
    yield
      election.failure shouldBe an [Exception]
      all (others.map(_.failure)) shouldBe an [Exception]
      term.result should be (Success(OptionalLong.empty()))
      state should be (TermState(0, "", 0, 0))

  atest("calls run off the caller's thread, and complete on the generic pool in the caller's thread context"):
    val threads = new TestThreadPool("aspen-election")
    val plugin = Executors.newSingleThreadExecutor((r: Runnable) => new Thread(r, "plugin-pool"))
    val gate = new CountDownLatch(1)
    @volatile var ranOn = ""
    val done = Promise[(String, Boolean)]()
    openRecord().flatMap: r =>
      // Even a supplier that blocks does not block the caller
      val s = AspenElectionStrategy(() =>
        ranOn = Thread.currentThread.getName
        gate.await(10, TimeUnit.SECONDS)
        Future.successful(r), threads)(using ExecutionContext.fromExecutorService(plugin))
      val context = threads.getThreadContext
      val stored = context.newStoredContext()
      try
        context.markAsSystemContext()
        s.onNewElection(nodeA, 1, ActionListener.wrap(
          _ => done.success((Thread.currentThread.getName, context.isSystemContext)), e => done.failure(e)))
      finally stored.close()
      done.isCompleted should be (false)
      gate.countDown()
      within(20.seconds, "the election")(done.future)
    .map: (thread, system) =>
      ranOn should be ("plugin-pool")
      thread should include ("[generic]")
      system should be (true)
    .andThen: _ =>
      threads.close()
      plugin.shutdown()

  atest("whatever a call throws reaches its listener as an Exception"):
    val causes = List(new AssertionError("an Error"), new Throwable("neither an Error nor an Exception"))
    for
      r <- openRecord()
      failed <- Future.traverse(causes): cause =>
        answered[StartJoinRequest](strategy(Flaky(r, Int.MaxValue, cause)).onNewElection(nodeA, 1, _))
      thrown <- answered[Heartbeat](heartbeats(() => throw new IllegalStateException("thrown")).readLatestHeartbeat)
    yield
      failed.map(_.failure.getCause) should be (causes)
      thrown.failure shouldBe an [IllegalStateException]

  // ---- Heartbeats ----

  atest("a record without a heartbeat has none to read; then the last one, which a claim leaves"):
    for
      r <- openRecord()
      h = heartbeats(() => Future.successful(r))
      _ <- r.claim(3, "node-a")
      none <- answered[Heartbeat](h.readLatestHeartbeat)
      term <- answered[OptionalLong](h.currentTerm)
      written <- answered[Void](h.writeHeartbeat(new Heartbeat(3, 1000), _))
      _ <- r.claim(4, "node-b")
      last <- answered[Heartbeat](h.readLatestHeartbeat)
    yield
      none.result should be (Success(null))
      term.result should be (Success(OptionalLong.of(3)))
      written.result should be (Success(null))
      last.result should be (Success(new Heartbeat(3, 1000)))

  atest("a transient failure of a heartbeat is retried within the interval"):
    for
      r <- openRecord()
      _ <- r.claim(1, "node-a")
      flaky = Flaky(r, failures = 3)
      beat = start[Void](heartbeats(flaky).writeHeartbeat(new Heartbeat(1, 1000), _))
      _ <- advance(Frequency / 2)
      state <- r.read()
    yield
      beat.result should be (Success(null))
      flaky.requests should be (4)
      // The time of the attempt that succeeded, 3 s after the first: the heartbeat must not be recorded as old already
      state should be (TermState(1, "node-a", 1, 4000))

  atest("a heartbeat that keeps failing is retried until the interval ends, then fails once"):
    for
      r <- openRecord()
      flaky = Flaky(r, failures = Int.MaxValue)
      beat = start[Void](heartbeats(flaky).writeHeartbeat(new Heartbeat(1, 1000), _))
      _ <- advance(Frequency - 2.seconds)
      _ = beat.completions should be (empty)
      _ <- advance(2.seconds)
      requests = flaky.requests
      failure = beat.failure
      _ <- advance(Frequency)
    yield
      failure shouldBe an [IOException]
      requests should be > 5
      flaky.requests should be (requests)
      beat.completions should have size 1

  /** Starts a heartbeat whose attempts all fail, and lets the first one do so: its retry is then scheduled */
  private def failing(record: Flaky): Future[Answer[Void]] =
    val beat = start[Void](heartbeats(record).writeHeartbeat(new Heartbeat(1, 1000), _))
    settle().map: _ =>
      beat.completions should be (empty)
      record.requests should be (1)
      beat

  atest("a retry that starts after the interval has ended fails the heartbeat with its last failure"):
    for
      r <- openRecord()
      flaky = Flaky(r, failures = Int.MaxValue)
      beat <- failing(flaky)
      _ = pool.pause((Frequency * 2).toMillis)
      _ <- settle()
    yield
      beat.failure should have message "no Aspen"
      flaky.requests should be (1)

  atest("a retry that throws fails the heartbeat"):
    for
      r <- openRecord()
      beat <- failing(Flaky(r, failures = Int.MaxValue))
      _ = pool.onGeneric = () => throw new AssertionError("thrown")
      _ = pool.advanceTo(pool.relativeTimeInMillis() + 2000)
      _ = pool.onGeneric = () => ()
      _ <- settle()
    yield
      beat.failure.getCause shouldBe an [AssertionError]

  atest("a call without time left fails its listener, and asks for no record"):
    for
      r <- openRecord()
      counted = Flaky(r, failures = 0)
      calls = AspenTermCalls(counted, pool)
      answers = List(Duration.Zero, -1.nano, -5.seconds).map(limit =>
        start[TermState](calls(limit, _)((record, left) => record.read(left))))
      _ <- settle()
    yield
      all (answers.map(_.failure)) shouldBe an [IOException]
      counted.requests should be (0)

  // ---- A node shutting down ----

  /** One of each call, and that of the current term, which answers empty where the others fail */
  private def oneOfEach(r: AspenTermRecord): (List[Answer[?]], Answer[OptionalLong]) =
    val s = strategy(() => Future.successful(r))
    val h = heartbeats(() => Future.successful(r))
    (List(start[StartJoinRequest](s.onNewElection(nodeA, 1, _)), start[Void](s.beforeCommit(0, 1, _)),
      start[Void](h.writeHeartbeat(new Heartbeat(0, 1), _)), start[Heartbeat](h.readLatestHeartbeat)),
      start[OptionalLong](h.currentTerm))

  atest("each call ends once when the scheduler rejects its timeout, and claims nothing"):
    for
      r <- openRecord()
      _ = pool.rejectsSchedules = true
      (others, term) = oneOfEach(r)
      _ <- settle()
      state <- r.read()
    yield
      all (others.map(_.failure)) shouldBe an [EsRejectedExecutionException]
      term.result should be (Success(OptionalLong.empty()))
      state.term should be (0)

  atest("each call ends once when the pool that completes it rejects"):
    for
      r <- openRecord()
      (others, term) = oneOfEach(r)
      _ = pool.rejectsTasks = true
      // The heartbeat is tried again once, and that is rejected when due
      _ <- advance(Frequency)
    yield
      all (others.map(_.failure)) shouldBe an [EsRejectedExecutionException]
      term.result should be (Success(OptionalLong.empty()))

  atest("a heartbeat ends once when its retry is rejected, as it is scheduled or when it is due"):
    for
      r <- openRecord()
      due <- failing(Flaky(r, failures = Int.MaxValue))
      _ = pool.rejectsTasks = true
      _ <- advance(Frequency)
      _ = pool.rejectsTasks = false
      scheduled = start[Void](heartbeats(Flaky(r, Int.MaxValue)).writeHeartbeat(new Heartbeat(1, 1000), _))
      _ = pool.rejectsSchedules = true
      _ <- advance(Frequency)
    yield
      due.failure shouldBe an [EsRejectedExecutionException]
      scheduled.failure shouldBe an [EsRejectedExecutionException]

  atest("a heartbeat at a superseded term fails at once, without a retry, and is recorded for no term"):
    for
      r <- openRecord()
      _ <- r.claim(1, "node-a")
      _ <- r.claim(2, "node-b")
      counted = Flaky(r, failures = 0)
      beat <- answered[Void](heartbeats(counted).writeHeartbeat(new Heartbeat(1, 1000), _))
      _ <- advance(Frequency)
      state <- r.read()
    yield
      beat.failure shouldBe a [TermSuperseded]
      counted.requests should be (1)
      state should be (TermState(2, "node-b", 0, 0))

  atest(LostHeartbeat):
    var lost = List.empty[TxPrepare]
    for
      r <- openRecord()
      _ <- r.claim(1, "node-a")
      _ <- waitForTransactionsToComplete()
      _ = net.dropTxMessage =
        case p: TxPrepare if p.fromClient && lost.headOption.forall(_.transactionId == p.transactionId) =>
          lost ::= p
          true
        case m => lost.headOption.exists(_.transactionId == m.transactionId)
      counted = Flaky(r, failures = 0)
      beat = start[Void](heartbeats(counted).writeHeartbeat(new Heartbeat(1, 1000), _))
      _ <- runUntil(lost.nonEmpty && lost.size == lost.head.txd.allDataStores.size)
      _ = beat.completions should be (empty)
      // The first attempt hangs: only Elasticsearch's time passes
      _ = pool.advanceTo(pool.relativeTimeInMillis() + (Frequency / 2).toMillis)
      _ <- runUntil(beat.completions.nonEmpty)
      second <- r.read()
      granted <- r.claim(2, "node-b")
      _ = net.dropTxMessage = _ => false
      _ = lost.foreach(net.deliverTransactionMessage)
      state <- r.read()
    yield
      beat.result should be (Success(null))
      counted.requests should be (2)
      second should be (TermState(1, "node-a", 1, 7000))
      granted should be (2)
      state should be (TermState(2, "node-b", 1, 7000))

  // ---- With Elasticsearch's heartbeat service ----

  /** A candidate's or master's side of Elasticsearch's own service over `record` */
  private final class Service(record: () => Future[AspenTermRecord]):
    private val store = heartbeats(record)
    val service = new StoreHeartbeatService(store, pool, TimeValue.timeValueMillis(Frequency.toMillis),
      TimeValue.timeValueMillis((Frequency * 2).toMillis), store.currentTerm)

    /** Whether a pre-vote round run now, in Elasticsearch's time, starts an election */
    def stands(): Future[Boolean] =
      var started = false
      new AtomicRegisterPreVoteCollector(service, () => started = true)
        .start(ClusterState.EMPTY_STATE, java.util.List.of())
      advance(1.second).map(_ => started)

  atest("two candidates of a new cluster: the last to claim leads, and its first heartbeat holds the other back"):
    for
      r <- openRecord()
      // Past the epoch by more than any limit, as real clocks are
      _ = pool.advanceTo(1.hour.toMillis)
      a = Service(() => Future.successful(r))
      b = Service(() => Future.successful(r))
      // Neither sees a heartbeat, so both stand
      both <- a.stands().zip(b.stands())
      termA <- answered[StartJoinRequest](strategy(() => Future.successful(r)).onNewElection(nodeA, 1, _))
      termB <- answered[StartJoinRequest](strategy(() => Future.successful(r)).onNewElection(nodeB, 1, _))
      leaderA = start[java.lang.Long](a.service.start(nodeA, termA.result.get.getTerm, _))
      leaderB = start[java.lang.Long](b.service.start(nodeB, termB.result.get.getTerm, _))
      _ <- runUntil(leaderA.completions.nonEmpty)
      _ <- advance(Frequency * 4)
      again <- a.stands()
      // The master dies
      _ = b.service.stop()
      early <- a.stands()
      _ <- advance(Frequency * 2)
      late <- a.stands()
      state <- r.read()
    yield
      both should be ((true, true))
      leaderA.result.get.longValue should be (2)
      leaderB.completions should be (empty)
      List(again, early, late) should be (List(false, false, true))
      state.heartbeatTerm should be (2)

  atest("a node without a state waits a heartbeat interval longer than one with a state, but not in a new cluster"):
    val withState = ClusterState.builder(new ClusterName("cluster-a")).version(1).build()
    for
      r <- openRecord()
      _ = pool.advanceTo(1.hour.toMillis)
      store = heartbeats(() => Future.successful(r))
      collectors = AspenPreVoteCollector.factory(store, pool, TimeValue.timeValueMillis(Frequency.toMillis), 2)
      stands = (state: ClusterState) =>
        var started = false
        collectors.create(null, () => started = true, _ => (), null, null, null).start(state, java.util.List.of())
        settle().map(_ => started)
      newCluster <- stands(ClusterState.EMPTY_STATE)
      _ <- r.claim(1, "node-a")
      _ <- r.heartbeat(1, pool.absoluteTimeInMillis())
      _ <- advance(Frequency * 2 - 1.second)
      early <- stands(withState)
      _ <- advance(1.second)
      expired <- stands(withState)
      without <- stands(ClusterState.EMPTY_STATE)
      _ <- advance(Frequency - 1.second)
      still <- stands(ClusterState.EMPTY_STATE)
      _ <- advance(1.second)
      last <- stands(ClusterState.EMPTY_STATE)
    yield
      newCluster should be (true)
      List(early, expired) should be (List(false, true))
      List(without, still, last) should be (List(false, false, true))

  atest("an idle master outlasts an Aspen outage, and goes on at its term"):
    for
      r <- openRecord()
      _ = pool.advanceTo(1.hour.toMillis)
      _ <- r.claim(1, "node-a")
      up = Future.successful(r)
      down = Future.failed(new IOException("no Aspen"))
      reachable = new java.util.concurrent.atomic.AtomicBoolean(true)
      a = Service(() => if reachable.get then up else down)
      leader = start[java.lang.Long](a.service.start(nodeA, 1, _))
      _ <- advance(1.second)
      before <- r.read()
      _ = reachable.set(false)
      _ <- advance(2.minutes)
      during <- r.read()
      _ = reachable.set(true)
      _ <- advance(Frequency)
      after <- r.read()
    yield
      leader.completions should be (empty)
      before.heartbeatTerm should be (1)
      during should be (before)
      after.term should be (1)
      after.heartbeatMillis should be > before.heartbeatMillis
