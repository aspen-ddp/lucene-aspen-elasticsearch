package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.lucene.index.Term
import org.apache.lucene.search.TermQuery
import org.elasticsearch.action.ActionFuture
import org.elasticsearch.action.admin.cluster.reroute.{ClusterRerouteRequest, TransportClusterRerouteAction}
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.search.SearchResponse
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand
import org.elasticsearch.common.Priority
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.engine.Engine
import org.elasticsearch.index.mapper.{IdFieldMapper, Uid}
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.index.shard.IndexShard
import org.elasticsearch.indices.IndicesService
import org.scalatest.Assertion
import org.scalatest.matchers.should.Matchers.*

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Operations the cluster suites share, on an Aspen index of `shards` shards and no replicas */
object AspenClusterOps:
  def aspenIndex(shards: Int, extra: (String, String)*): Settings =
    val b = Settings.builder()
      .put("index.number_of_shards", shards)
      .put(AspenStoreSettings.Enabled.getKey, true)
    extra.foreach((k, v) => b.put(k, v))
    b.build()

  def create(cluster: TestCluster, index: String, settings: Settings): Unit =
    cluster.client(cluster.running.head).admin().indices().prepareCreate(index).setSettings(settings).get()
    cluster.waitForGreen(index)

  /** Indexes documents `ids` in one bulk request, waiting until they are searchable; fails on any item's failure */
  def indexDocs(cluster: TestCluster, index: String, ids: Range): Unit =
    val bulk = cluster.client(cluster.master).prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL)
    for i <- ids do
      bulk.add(new IndexRequest(index).id(i.toString).source(Map[String, Any]("n" -> i).asJava))
    val response = bulk.get()
    if response.hasFailures then
      fail(response.buildFailureMessage())

  /** Waits until `index` is green with no shard relocating or initializing, every task queued so far run by the
    * master: since primaries move, the balancer may still be moving a shard of a green index (a restarted node's share,
    * or a shard placed off its desired node after a failed allocation)
    */
  def waitForSettled(cluster: TestCluster, index: String, within: FiniteDuration = TestCluster.Timeout): Unit =
    val timeout = TestCluster.timeValue(within)
    val health = cluster.client(cluster.master).admin().cluster().prepareHealth(timeout, index)
      .setWaitForGreenStatus().setWaitForNoRelocatingShards(true).setWaitForNoInitializingShards(true)
      .setWaitForEvents(Priority.LANGUID).setTimeout(timeout).get()
    if health.isTimedOut then
      fail(s"$index did not settle: ${health.getStatus}, ${health.getRelocatingShards} relocating, " +
        s"${health.getInitializingShards} initializing")

  def count(cluster: TestCluster, index: String): Long =
    cluster.client(cluster.master).prepareSearch(index).setSize(0).setTrackTotalHits(true).get()
      .getHits.getTotalHits.value()

  /** A node holding a shard of `index` that is not the elected master */
  def victim(cluster: TestCluster, index: String, shards: Int): Int =
    val master = cluster.master
    (0 until shards).map(cluster.nodeOf(index, _)).find(_ != master)
      .getOrElse(fail(s"Every shard of $index is on the master"))

  def shardsOf(cluster: TestCluster, index: String): Seq[ShardRouting] =
    cluster.state(cluster.master).routingTable(ProjectId.DEFAULT).allShards(index).asScala.toSeq

  /** Records, from now on, every copy of `index` the master sees with a failed allocation behind it (a failed shard is
    * unassigned, then initializing again, its `UnassignedInfo` counting the failure until it starts)
    */
  def watchFailedAllocations(cluster: TestCluster, index: String): ConcurrentLinkedQueue[String] =
    val failed = ConcurrentLinkedQueue[String]()
    cluster.clusterService(cluster.master).addListener: event =>
      Option(event.state.routingTable(ProjectId.DEFAULT).index(index)).foreach: table =>
        table.allShards().iterator().asScala.flatMap(_.allShards().iterator().asScala).foreach: shard =>
          Option(shard.unassignedInfo).filter(_.failedAllocations > 0).foreach(info => failed.add(s"$shard: $info"))
    failed

  /** The `write.lock` waits node `i` has had so far */
  def lockWaits(cluster: TestCluster, i: Int): Int =
    TestAspenSystems.writeLockWaits(cluster.systemId.get, cluster.nodeName(i)).size

  /** `index`'s primary term of shard `shard` */
  def term(cluster: TestCluster, index: String, shard: Int = 0): Long =
    cluster.state().metadata.getProject(ProjectId.DEFAULT).index(index).primaryTerm(shard)

  /** Moves `index`'s shard `shard` from node `from` to node `to` by a reroute `move` */
  def move(cluster: TestCluster, index: String, shard: Int, from: Int, to: Int): Unit =
    val timeout = TestCluster.timeValue(TestCluster.Timeout)
    val request = new ClusterRerouteRequest(timeout, timeout)
      .add(new MoveAllocationCommand(index, shard, cluster.nodeName(from), cluster.nodeName(to), ProjectId.DEFAULT))
    cluster.client(cluster.master).execute(TransportClusterRerouteAction.TYPE, request).get()

  /** Polls `condition` until it holds or `within` passes; whether it held */
  def eventually(within: FiniteDuration)(condition: => Boolean): Boolean =
    val deadline = System.nanoTime() + within.toNanos
    var held = condition
    while !held && System.nanoTime() < deadline do
      Thread.sleep(50)
      held = condition
    held

  /** Node `node`'s copy of `index`'s shard `shard` */
  def shardOn(cluster: TestCluster, node: Int, index: String, shard: Int = 0): IndexShard =
    cluster.node(node).injector().getInstance(classOf[IndicesService]).indexServiceSafe(
      cluster.state().metadata.getProject(ProjectId.DEFAULT).index(index).getIndex).getShard(shard)

  /** The running node holding `shard` */
  def nodeOf(cluster: TestCluster, shard: ShardRouting): Int =
    cluster.running.find(cluster.nodeId(_) == shard.currentNodeId)
      .getOrElse(fail(s"$shard is on no running node"))

  /** The nodes holding the replicas of `index`, one for each */
  def replicaNodes(cluster: TestCluster, index: String): Seq[Int] =
    shardsOf(cluster, index).filterNot(_.primary).map(nodeOf(cluster, _))

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  /** Starts a search for document `id` on node `node`'s copy of shard 0 */
  def startSearch(cluster: TestCluster, node: Int, index: String, id: String): ActionFuture[SearchResponse] =
    cluster.client(cluster.master).prepareSearch(index)
      .setPreference(s"_shards:0|_only_nodes:${cluster.nodeId(node)}")
      .setQuery(QueryBuilders.idsQuery().addIds(id)).setSize(0).setTrackTotalHits(true).execute()

  /** How many documents with id `id` a search on node `node`'s copy of shard 0 finds */
  def foundOn(cluster: TestCluster, node: Int, index: String, id: String): Long =
    startSearch(cluster, node, index, id).actionGet(timeout).getHits.getTotalHits.value()

  def put(cluster: TestCluster, index: String, id: String,
          refresh: WriteRequest.RefreshPolicy = WriteRequest.RefreshPolicy.NONE): Unit =
    cluster.client(cluster.master).prepareIndex(index).setId(id).setSource("body", s"hello $id")
      .setRefreshPolicy(refresh).get(timeout)

  /** Sets `index`'s number of replicas, without waiting for them to be placed or recovered */
  def requestReplicas(cluster: TestCluster, index: String, replicas: Int): Unit =
    cluster.client().admin().indices().prepareUpdateSettings(index)
      .setSettings(Settings.builder().put("index.number_of_replicas", replicas)).get()

  def setReplicas(cluster: TestCluster, index: String, replicas: Int): Unit =
    requestReplicas(cluster, index, replicas)
    cluster.waitForGreen(index)

  /** The running node holding `index`'s primary of shard 0 */
  def primaryNode(cluster: TestCluster, index: String): Int =
    shardsOf(cluster, index).find(_.primary).map(nodeOf(cluster, _)).get

  /** Whether the reader of node `node`'s engine of `index`'s shard `shard` shows document `id`, read without a search
    * (which would mark the shard searched, or wait for a refresh)
    */
  def shownByEngine(cluster: TestCluster, node: Int, index: String, id: String, shard: Int = 0): Boolean =
    val engine = shardOn(cluster, node, index, shard).getEngineOrNull
    Using.resource(engine.acquireSearcher("test", Engine.SearcherScope.EXTERNAL)): searcher =>
      searcher.count(new TermQuery(new Term(IdFieldMapper.NAME, Uid.encodeId(id)))) == 1

  /** The search engine of node `node`'s replica of `index`'s shard `shard` */
  def searchEngineOn(cluster: TestCluster, node: Int, index: String, shard: Int = 0): AspenSearchEngine =
    shardOn(cluster, node, index, shard).getEngineOrNull match
      case e: AspenSearchEngine => e
      case other => fail(s"${cluster.nodeName(node)}'s copy of $index runs $other, not an AspenSearchEngine")

  /** Searches node `node`'s replica of `index` until its engine is not held. A new index's replica may start held: its
    * recovery's wake fails if the primary's node, or its own, has yet to apply the cluster state that starts the
    * primary. Unsearched, it would stay so; searched, it wakes the primary. The replica is not search-idle after this
    */
  def awaitNotHeld(cluster: TestCluster, node: Int, index: String): Assertion =
    eventually(30.seconds):
      foundOn(cluster, node, index, "none") == 0 && !searchEngineOn(cluster, node, index).held
    .shouldBe(true)

  /** Counts the Aspen polls of node `node`'s replica of `index` from now on */
  def countPolls(cluster: TestCluster, node: Int, index: String): AtomicInteger =
    val polls = new AtomicInteger()
    searchEngineOn(cluster, node, index).beforeAspenRefresh = () => polls.incrementAndGet(): Unit
    polls

  /** `index`'s primary node, once its copy is search-idle */
  def idlePrimary(cluster: TestCluster, index: String): Int =
    val primary = primaryNode(cluster, index)
    eventually(30.seconds)(shardOn(cluster, primary, index).isSearchIdle) shouldBe true
    primary

  /** Writes `id` to a search-idle primary and checks that more than a refresh interval later (the shard's own, so at
    * least one scheduled refresh has come) its engine still does not show it: its scheduled refreshes were skipped, so
    * nothing was published
    */
  def putHeldBack(cluster: TestCluster, index: String, primary: Int, id: String): Assertion =
    put(cluster, index, id)
    val interval = shardOn(cluster, primary, index).indexSettings.getRefreshInterval
    interval.millis should be > 0L
    Thread.sleep(interval.millis + 1000)
    shownByEngine(cluster, primary, index, id) shouldBe false
    shardOn(cluster, primary, index).hasRefreshPending shouldBe true

  /** How many of `ids` `index` holds, after a refresh */
  def countIds(cluster: TestCluster, index: String, ids: Iterable[String]): Long =
    cluster.client(cluster.master).admin().indices().prepareRefresh(index).get()
    cluster.client(cluster.master).prepareSearch(index).setQuery(QueryBuilders.idsQuery().addIds(ids.toSeq*))
      .setSize(0).setTrackTotalHits(true).get().getHits.getTotalHits.value()

  /** Indexes one document after another (ids `w0`, `w1`, ...) into `index` through node `node`'s client (no refresh)
    * until stopped, recording each acknowledged id and each failure. With `stopOnFailure` it stops at the first
    * failure, which the test reports; without, it goes on (a failover may fail a write: only acknowledged ones count).
    * One write at a time, 10 ms apart.
    * Run by `indexing`, which stops it
    */
  final class Indexer(cluster: TestCluster, index: String, node: Int, stopOnFailure: Boolean):
    val acked = ConcurrentLinkedQueue[String]()
    val failures = ConcurrentLinkedQueue[Throwable]()
    /** How many writes were sent so far, acknowledged or not */
    val sent = AtomicLong()
    /** The number of the write being sent and not yet answered, -1 between writes */
    private val current = AtomicLong(-1)
    @volatile private var running = true

    private def write(): Unit =
      var i = 0
      while running && (!stopOnFailure || failures.isEmpty) do
        val id = s"w$i"
        sent.incrementAndGet()
        current.set(i)
        try
          cluster.client(node).prepareIndex(index).setId(id).setSource("n", i)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.NONE).get(TestCluster.timeValue(TestCluster.Timeout))
          acked.add(id)
        catch case e: Exception => failures.add(e)
        finally current.set(-1)
        i += 1
        // Paced, so that it does not starve the rest of the test run's parallel suites of CPU
        Thread.sleep(10)

    // What ends the thread fails the test that waits for its writes
    private val thread = new Thread((() => try write() catch case e: Throwable => failures.add(e): Unit): Runnable,
      s"indexer-$index")

    /** Waits until at least `n` more documents are acknowledged; on timeout, or at once if the thread has ended, fails
      * with what became of the writes
      */
    def await(n: Int): Unit =
      val (sentBefore, ackedBefore) = (sent.get, acked.size)
      def acknowledged: Boolean = acked.size >= ackedBefore + n
      eventually(TestCluster.Timeout)(acknowledged || !thread.isAlive)
      if !acknowledged then
        fail(s"$n more writes to $index were not acknowledged within ${TestCluster.Timeout}, or the indexer ended: " +
          s"${sent.get - sentBefore} were sent and ${acked.size - ackedBefore} acknowledged meanwhile, " +
          s"${sent.get} and ${acked.size} in all; ${failures.size} failed${failures.asScala.map(e => s"\n  $e").mkString}")

    /** Waits until one write stays unanswered for 100 ms from now on: in flight all that time, whatever holds it.
      * `current` is set just before the send and cleared just after the answer, so a write seen once may already be
      * answered; seen again 100 ms later, the same write was unanswered throughout
      */
    def awaitInFlight(): Unit =
      def stillUnanswered(): Boolean =
        val seen = current.get
        seen >= 0 && {
          Thread.sleep(100)
          current.get == seen
        }
      eventually(TestCluster.Timeout)(stillUnanswered()) shouldBe true

    def stop(): Unit =
      running = false
      thread.join(TestCluster.Timeout.toMillis * 2)

    /** Stops, and asserts some documents were acknowledged and every one is found; with `stopOnFailure`, that nothing
      * failed and `index` holds `others` documents besides
      */
    def verify(others: Long = 0): Unit =
      stop()
      if stopOnFailure then
        withClue(s"${failures.asScala.headOption.map(e => e.toString).getOrElse("")}: "):
          failures.size shouldBe 0
      acked.size should be > 0
      countIds(cluster, index, acked.asScala) shouldBe acked.size
      if stopOnFailure then
        cluster.client(cluster.master).prepareSearch(index).setSize(0).setTrackTotalHits(true).get()
          .getHits.getTotalHits.value() shouldBe acked.size + others

    // Last, as it uses the fields above
    thread.start()

  /** The bound on a primary relocation run while an `Indexer` writes. The source's pre-flush then runs alongside the
    * indexer's writes, each of which syncs the translog to Aspen; the in-memory Aspen system runs on its suite's
    * single (serial) thread, so the pre-flush's Aspen operations queue behind those syncs and every other node's work.
    * Under the whole test run's load that has taken a pre-flush past 30 s (with no transaction conflicts: queueing
    * alone), while an idle one takes milliseconds
    */
  val MoveWhileIndexingTimeout: FiniteDuration = 90.seconds

  /** Runs `body` with an `Indexer` of `index` through node `node`'s client, stopped when `body` ends */
  def indexing[T](cluster: TestCluster, index: String, node: Int, stopOnFailure: Boolean = true)
                 (body: Indexer => T): T =
    val indexer = Indexer(cluster, index, node, stopOnFailure)
    try body(indexer)
    finally indexer.stop()
