package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.ExceptionsHelper
import org.elasticsearch.action.{ActionFuture, ActionListenerResponseHandler}
import org.elasticsearch.action.search.SearchResponse
import org.elasticsearch.action.support.PlainActionFuture
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.cluster.routing.IndexRouting
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.index.shard.ShardNotInPrimaryModeException
import org.elasticsearch.transport.{TransportRequestOptions, TransportResponseHandler, TransportService}

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Promise
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Aspen shards going search-idle as a group, on a cluster of in-process nodes: while no copy of a shard is searched
  * its primary publishes nothing, its search replicas being held back (`TransportAspenHoldBackAction`), and the next
  * search on one wakes the primary first (`TransportAspenWakeAction`), so it finds every write at once, not
  * eventually. Whatever fails between them costs refreshes or waiting, never a stale search. See
  * docs/superpowers/specs/2026-12-25-group-wide-search-idling-design.md
  *
  * Indices refresh every 5 s, Aspen indices' default: an explicit interval would stop any copy from idling
  */
class AspenGroupIdleSuite extends AspenElasticsearchSuite:
  import AspenClusterOps.*

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  /** Aspen indices' default refresh interval */
  private val Interval = 5.seconds

  /** Settings of an index of one shard whose copies are search-idle a second after their last search */
  private def idling(replicas: Int, extra: (String, String)*): Settings =
    aspenIndex(1, Seq("index.number_of_replicas" -> replicas.toString, "index.search.idle.after" -> "1s") ++ extra*)

  /** Leaves `index` unsearched until every replica is held: its primary asks them at the first scheduled refresh with
    * something to refresh (a document `seed`), so skips the next. That refresh runs on while they answer, and the next
    * is scheduled an interval after it ends, so this waits for its end too. Its primary's node and its replicas'
    */
  private def awaitHeld(cluster: TestCluster, index: String): (Int, Seq[Int]) =
    val primary = idlePrimary(cluster, index)
    val replicas = replicaNodes(cluster, index)
    eventually(30.seconds)(replicas.forall(shardOn(cluster, _, index).isSearchIdle)) shouldBe true
    put(cluster, index, "seed")
    eventually(30.seconds)(replicas.forall: node =>
      searchEngineOn(cluster, node, index).held && shardOn(cluster, node, index).hasRefreshPending) shouldBe true
    eventually(30.seconds)(shownByEngine(cluster, primary, index, "seed")) shouldBe true
    (primary, replicas)

  /** How many wakes node `node` has received, as the node of their primary, for every index of the cluster */
  private def wakesReceived(cluster: TestCluster, node: Int): Long =
    cluster.node(node).injector().getInstance(classOf[TransportService])
      .getRequestHandler(TransportAspenWakeAction.NodeName).getStats.requestCount

  /** The node of `index`'s one replica that is on none of `before` */
  private def addedReplica(cluster: TestCluster, index: String, before: Seq[Int]): Int =
    val added = replicaNodes(cluster, index).diff(before)
    added should have size 1
    added.head

  private def hits(search: ActionFuture[SearchResponse]): Long =
    search.actionGet(timeout).getHits.getTotalHits.value()

  /** Runs `body` while node `node`'s copy of `index` is searched every 200 ms, once a first search is done */
  private def searching[T](cluster: TestCluster, node: Int, index: String)(body: => T): T =
    val failures = new ConcurrentLinkedQueue[Throwable]()
    foundOn(cluster, node, index, "none") shouldBe 0
    @volatile var running = true
    val searcher = new Thread((() =>
      while running do
        try foundOn(cluster, node, index, "none")
        catch case e: Exception => failures.add(e)
        Thread.sleep(200)): Runnable, s"searcher-$index")
    searcher.start()
    val res =
      try body
      finally
        running = false
        searcher.join(TestCluster.Timeout.toMillis * 2)
    failures.asScala.toSeq shouldBe empty
    res

  /** Whether a non-realtime get of `id` on node `node`'s copy of `index` finds it */
  private def gets(cluster: TestCluster, node: Int, index: String, id: String): Boolean =
    cluster.client(cluster.master).prepareGet(index, id).setRealtime(false)
      .setPreference(s"_only_nodes:${cluster.nodeId(node)}").get(timeout).isExists

  /** As `gets`, by a multi-get */
  private def multiGets(cluster: TestCluster, node: Int, index: String, id: String): Boolean =
    val item = cluster.client(cluster.master).prepareMultiGet().add(index, id).setRealtime(false)
      .setPreference(s"_only_nodes:${cluster.nodeId(node)}").get(timeout).getResponses()(0)
    item.getFailure shouldBe null
    item.getResponse.isExists

  /** Repeats `read` every 200 ms until it answers true or `within` passes; whether it did */
  private def reading(within: FiniteDuration)(read: => Boolean): Boolean =
    val end = within.fromNow
    var done = read
    while !done && end.hasTimeLeft() do
      Thread.sleep(200)
      done = read
    done

  /** How soon a replica that is only read by gets shows a write: two refresh intervals, and some time to do it */
  private val CatchUp = Interval * 2 + 5.seconds

  /** Holds a write back from a held replica, then reads it there by `get` alone until it is found */
  private def catchesUp(get: (TestCluster, Int, String, String) => Boolean) =
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", idling(1))
      val (primary, replicas) = awaitHeld(cluster, "aspen")
      putHeldBack(cluster, "aspen", primary, "a")
      searchEngineOn(cluster, replicas.head, "aspen").held shouldBe true
      reading(CatchUp)(get(cluster, replicas.head, "aspen", "a")) shouldBe true

  atest("a replica read only by non-realtime gets catches up"):
    catchesUp(gets)

  atest("the same by multi-get"):
    catchesUp(multiGets)

  atest("a replica being read by non-realtime gets is not held, and shows new writes"):
    withAspenCluster(2): cluster =>
      // Longer than the pauses a loaded machine puts between two gets, but shorter than the refresh interval
      create(cluster, "aspen", idling(1, "index.search.idle.after" -> "3s"))
      val replica = replicaNodes(cluster, "aspen").head
      // Elasticsearch answers a get of an index without a mapping before it reaches the engine
      put(cluster, "aspen", "seed")
      awaitNotHeld(cluster, replica, "aspen")
      // Until only the gets keep it from idling, not the search above
      reading(30.seconds):
        gets(cluster, replica, "aspen", "seed") && shardOn(cluster, replica, "aspen").isSearchIdle
      .shouldBe(true)
      // More than one: the first scheduled refresh with something to refresh runs whatever the replica answers
      for i <- 0 until 2 do
        withClue(s"a$i: "):
          put(cluster, "aspen", s"a$i")
          reading(CatchUp)(gets(cluster, replica, "aspen", s"a$i")) shouldBe true
          searchEngineOn(cluster, replica, "aspen").held shouldBe false
      succeed

  atest("realtime gets on a replica leave the group idle"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", idling(1))
      val (primary, replicas) = awaitHeld(cluster, "aspen")
      // Shown by the primary already, so its translog does not answer the get, and the replica's engine does
      cluster.client(cluster.master).prepareGet("aspen", "seed").setRealtime(true)
        .setPreference(s"_only_nodes:${cluster.nodeId(replicas.head)}").get(timeout).isExists shouldBe true
      searchEngineOn(cluster, replicas.head, "aspen").timeSinceGet shouldBe None
      putHeldBack(cluster, "aspen", primary, "a")
      searchEngineOn(cluster, replicas.head, "aspen").held shouldBe true

  atest("with one replica unsearched, the primary holds writes back; the replica's next search finds them"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", idling(1))
      val (primary, replicas) = awaitHeld(cluster, "aspen")
      putHeldBack(cluster, "aspen", primary, "a")
      foundOn(cluster, replicas.head, "aspen", "a") shouldBe 1

  atest("with two replicas likewise, and each finds them"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", idling(2))
      val (primary, replicas) = awaitHeld(cluster, "aspen")
      replicas should have size 2
      putHeldBack(cluster, "aspen", primary, "a")
      for node <- replicas do
        withClue(s"${cluster.nodeName(node)}: "):
          foundOn(cluster, node, "aspen", "a") shouldBe 1
      succeed

  atest("one searched replica of two keeps the primary refreshing"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", idling(2))
      val primary = idlePrimary(cluster, "aspen")
      searching(cluster, replicaNodes(cluster, "aspen").head, "aspen"):
        // More than one: the scheduled refresh that first asks the replicas runs whatever they answer
        for i <- 0 until 3 do
          withClue(s"a$i: "):
            put(cluster, "aspen", s"a$i")
            eventually(Interval * 2)(shownByEngine(cluster, primary, "aspen", s"a$i")) shouldBe true
        succeed

  atest("a searched primary asks nobody"):
    withAspenCluster(2): cluster =>
      // Longer than the pauses a loaded machine puts between two searches, but shorter than the refresh interval, so
      // that the replica would be held if it were asked
      create(cluster, "aspen", idling(1, "index.search.idle.after" -> "3s"))
      val primary = primaryNode(cluster, "aspen")
      val replica = replicaNodes(cluster, "aspen").head
      searching(cluster, primary, "aspen"):
        awaitNotHeld(cluster, replica, "aspen")
        // Idle again, so that it would consent if it were asked
        eventually(30.seconds)(shardOn(cluster, replica, "aspen").isSearchIdle) shouldBe true
        val end = (Interval * 2).fromNow
        var i = 0
        while end.hasTimeLeft() do
          put(cluster, "aspen", s"a$i")
          i += 1
          searchEngineOn(cluster, replica, "aspen").held shouldBe false
          Thread.sleep(200)
        // It did refresh, so could have asked
        shownByEngine(cluster, primary, "aspen", "a0") shouldBe true

  atest("can_match does not skip a held replica"):
    withAspenCluster(2): cluster =>
      // Two shards: Elasticsearch runs the can_match phase only on more shards than the pre-filter size, at least 1. A
      // date: the only field type whose range queries it checks against the values a shard shows
      cluster.client(cluster.master).admin().indices().prepareCreate("aspen")
        .setSettings(aspenIndex(2, "index.number_of_replicas" -> "1", "index.search.idle.after" -> "1s"))
        .setMapping("at", "type=date,format=epoch_millis").get(timeout)
      cluster.waitForGreen("aspen")
      val client = cluster.client(cluster.master)
      def index(id: String, at: Long): Unit =
        client.prepareIndex("aspen").setId(id).setSource("at", at).get(timeout)
      val copies = shardsOf(cluster, "aspen")
      eventually(30.seconds)(copies.forall(c => shardOn(cluster, nodeOf(cluster, c), "aspen", c.id).isSearchIdle))
        .shouldBe(true)
      for i <- 0 until 20 do index(s"seed-$i", i)
      eventually(30.seconds)(copies.filterNot(_.primary).forall: c =>
        val node = nodeOf(cluster, c)
        searchEngineOn(cluster, node, "aspen", c.id).held && shardOn(cluster, node, "aspen", c.id).hasRefreshPending)
        .shouldBe(true)
      // The refreshes that asked have ended (see `awaitHeld`)
      eventually(30.seconds)(copies.filter(_.primary).forall: c =>
        !shardOn(cluster, nodeOf(cluster, c), "aspen", c.id).getEngineOrNull.refreshNeeded()) shouldBe true
      index("beyond", 1000)
      Thread.sleep(Interval.toMillis + 1000)
      val shard = IndexRouting.fromIndexMetadata(
        cluster.state().metadata.getProject(ProjectId.DEFAULT).index("aspen")).getShard("beyond", null)
      def node(primary: Boolean): Int =
        nodeOf(cluster, copies.find(c => c.id == shard && c.primary == primary).get)
      shownByEngine(cluster, node(primary = true), "aspen", "beyond", shard) shouldBe false
      // On two nodes, this one has the replica of the document's shard and one copy of the other
      def atLeast(at: Long): SearchResponse =
        client.prepareSearch("aspen").setPreference(s"_only_nodes:${cluster.nodeId(node(primary = false))}")
          .setPreFilterShardSize(1).setQuery(QueryBuilders.rangeQuery("at").gte(at)).setTrackTotalHits(true)
          .get(timeout)
      atLeast(500).getHits.getTotalHits.value() shouldBe 1
      // The phase does run, and skips shards that show everything and hold nothing matching
      atLeast(5000).getSkippedShards shouldBe 2

  atest("an explicit _refresh of a held group, then more writes: the next search finds them"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", idling(1))
      val (primary, replicas) = awaitHeld(cluster, "aspen")
      put(cluster, "aspen", "a")
      cluster.client(cluster.master).admin().indices().prepareRefresh("aspen").get(timeout).getFailedShards shouldBe 0
      shownByEngine(cluster, replicas.head, "aspen", "a") shouldBe true
      putHeldBack(cluster, "aspen", primary, "b")
      foundOn(cluster, replicas.head, "aspen", "b") shouldBe 1

  atest("asks failing: the primary keeps refreshing"):
    withAspenCluster(2): cluster =>
      // Its own name: `failing` is shared by every cluster of the test run
      val index = "aspen-asks-failing"
      TransportAspenHoldBackAction.failing.add(index)
      try
        create(cluster, index, idling(1))
        awaitNotHeld(cluster, replicaNodes(cluster, index).head, index)
        val primary = idlePrimary(cluster, index)
        // More than one: the scheduled refresh that first asks runs whatever is answered
        for i <- 0 until 3 do
          withClue(s"a$i: "):
            put(cluster, index, s"a$i")
            eventually(Interval * 2)(shownByEngine(cluster, primary, index, s"a$i")) shouldBe true
        searchEngineOn(cluster, replicaNodes(cluster, index).head, index).held shouldBe false
      finally TransportAspenHoldBackAction.failing.remove(index)

  atest("wakes failing: a search waits, and finds the writes once they succeed"):
    withAspenCluster(2): cluster =>
      val index = "aspen-wakes-failing"
      create(cluster, index, idling(1))
      val (primary, replicas) = awaitHeld(cluster, index)
      putHeldBack(cluster, index, primary, "a")
      TransportAspenWakeAction.failing.add(index)
      try
        val search = startSearch(cluster, replicas.head, index, "a")
        Thread.sleep(3000)
        search.isDone shouldBe false
        TransportAspenWakeAction.failing.remove(index)
        eventually(10.seconds)(search.isDone) shouldBe true
        hits(search) shouldBe 1
      finally TransportAspenWakeAction.failing.remove(index)

  atest("a second replica of an idle group finds the held-back writes at its first search"):
    withAspenCluster(3): cluster =>
      // Its own name: `withheld` is shared by every cluster of the test run
      val index = "aspen-recovery-wake-withheld"
      create(cluster, index, idling(1))
      val (primary, replicas) = awaitHeld(cluster, index)
      putHeldBack(cluster, index, primary, "a")
      val written = shardOn(cluster, primary, index).seqNoStats.getMaxSeqNo
      // The first replica's recovery woke the primary too
      val before = wakesReceived(cluster, primary)
      val released = Promise[Unit]()
      TransportAspenWakeAction.withheld.put(index, released.future)
      try
        requestReplicas(cluster, index, 2)
        eventually(15.seconds)(wakesReceived(cluster, primary) == before + 1) shouldBe true
        val added = addedReplica(cluster, index, replicas)
        // The engine opens only once the wake is answered, so on what the wake published. That it shows the write would
        // not prove it: the primary's next scheduled refresh publishes it too, as this copy has not consented
        eventually(2.seconds)(shardOn(cluster, added, index).getEngineOrNull != null) shouldBe false
        released.success(())
        cluster.waitForGreen(index)
        val engine = searchEngineOn(cluster, added, index)
        engine.getMaxSeqNo shouldBe written
        engine.held shouldBe false
        foundOn(cluster, added, index, "a") shouldBe 1
      finally
        TransportAspenWakeAction.withheld.remove(index)
        released.trySuccess(())

  atest("a replica recovers though its wake is never answered, and starts held"):
    withAspenCluster(3): cluster =>
      val index = "aspen-recovery-wake-unanswered"
      create(cluster, index, idling(1))
      val (primary, replicas) = awaitHeld(cluster, index)
      val before = wakesReceived(cluster, primary)
      val released = Promise[Unit]()
      TransportAspenWakeAction.withheld.put(index, released.future)
      try
        requestReplicas(cluster, index, 2)
        cluster.waitForGreen(index, 30.seconds)
        // It was received, and nothing answered it: the recovery went on at its timeout
        wakesReceived(cluster, primary) should be > before
        searchEngineOn(cluster, addedReplica(cluster, index, replicas), index).held shouldBe true
      finally
        TransportAspenWakeAction.withheld.remove(index)
        released.trySuccess(())

  atest("a replica recovers though its wake fails, and catches up"):
    withAspenCluster(3): cluster =>
      val index = "aspen-recovery-wake-failing"
      create(cluster, index, idling(1))
      val (primary, replicas) = awaitHeld(cluster, index)
      putHeldBack(cluster, index, primary, "a")
      TransportAspenWakeAction.failing.add(index)
      try
        requestReplicas(cluster, index, 2)
        cluster.waitForGreen(index, 30.seconds)
        val added = addedReplica(cluster, index, replicas)
        searchEngineOn(cluster, added, index).held shouldBe true
        TransportAspenWakeAction.failing.remove(index)
        eventually(15.seconds)(foundOn(cluster, added, index, "a") == 1) shouldBe true
      finally TransportAspenWakeAction.failing.remove(index)

  atest("a replica of a primary on an older plugin, which does not know the wake, recovers not held"):
    withAspenCluster(2): cluster =>
      val index = "aspen-recovery-wake-unknown"
      create(cluster, index, idling(0))
      TransportAspenWakeAction.unknown.add(index)
      // Nor does an older primary ask
      TransportAspenHoldBackAction.failing.add(index)
      try
        val before = wakesReceived(cluster, primaryNode(cluster, index))
        setReplicas(cluster, index, 1)
        wakesReceived(cluster, primaryNode(cluster, index)) shouldBe before + 1
        searchEngineOn(cluster, replicaNodes(cluster, index).head, index).held shouldBe false
      finally
        TransportAspenWakeAction.unknown.remove(index)
        TransportAspenHoldBackAction.failing.remove(index)

  atest("a replica of an index with an explicit refresh interval recovers without a wake"):
    withAspenCluster(2): cluster =>
      val index = "aspen-recovery-explicit-interval"
      // A wake would fail, and leave the engine held
      TransportAspenWakeAction.failing.add(index)
      try
        create(cluster, index, idling(1, "index.refresh_interval" -> "1s"))
        searchEngineOn(cluster, replicaNodes(cluster, index).head, index).held shouldBe false
      finally TransportAspenWakeAction.failing.remove(index)

  atest("an inactive replica does not poll on an announcement"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", idling(1, "index.aspen.replica_fallback_poll_interval" -> "1h"))
      val replica = replicaNodes(cluster, "aspen").head
      val shard = shardOn(cluster, replica, "aspen")
      eventually(30.seconds)(shard.isSearchIdle) shouldBe true
      shard.flushOnIdle(0)
      shard.isActive shouldBe true
      val polls = countPolls(cluster, replica, "aspen")
      put(cluster, "aspen", "a")
      cluster.client(cluster.master).admin().indices().prepareFlush("aspen").get(timeout).getFailedShards shouldBe 0
      eventually(10.seconds)(searchEngineOn(cluster, replica, "aspen").announcementUnshown) shouldBe true
      Thread.sleep(2000)
      polls.get shouldBe 0

  atest("a node refuses an ask for a copy it does not hold or from a node not the primary's, and a wake of a primary " +
    "it does not hold"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", idling(1))
      val replica = replicaNodes(cluster, "aspen").head
      awaitNotHeld(cluster, replica, "aspen")
      val shard = shardOn(cluster, replica, "aspen")
      eventually(30.seconds)(shard.isSearchIdle) shouldBe true
      val transport = cluster.node(replica).injector().getInstance(classOf[TransportService])
      def ask(copy: String, primaryNode: String): HoldBackAnswer =
        val asked = new PlainActionFuture[AspenHoldBackResponse]()
        transport.sendRequest(transport.getLocalNode, TransportAspenHoldBackAction.NodeName,
          new AspenHoldBackRequest(shard.shardId, copy, primaryNode), TransportRequestOptions.EMPTY,
          new ActionListenerResponseHandler[AspenHoldBackResponse](asked, in => new AspenHoldBackResponse(in),
            TransportResponseHandler.TRANSPORT_WORKER))
        asked.actionGet(timeout).answer
      val copy = shard.routingEntry.allocationId.getId
      val primary = cluster.nodeId(primaryNode(cluster, "aspen"))
      ask("another-copy", primary) shouldBe HoldBackAnswer.Refuse(Duration.Zero)
      // Asked from a node that is not the primary's in the state this one has applied, as by a relocation's target
      // before its start is applied here: the copy's wake would go to another node
      ask(copy, cluster.nodeId(replica)) shouldBe HoldBackAnswer.Refuse(Duration.Zero)
      searchEngineOn(cluster, replica, "aspen").held shouldBe false
      ask(copy, primary) shouldBe HoldBackAnswer.Consent
      searchEngineOn(cluster, replica, "aspen").held shouldBe true
      val woken = new PlainActionFuture[AspenWakeResponse]()
      transport.sendRequest(transport.getLocalNode, TransportAspenWakeAction.NodeName,
        new AspenWakeRequest(shard.shardId, shard.routingEntry.allocationId.getId, timeout),
        TransportRequestOptions.EMPTY,
        new ActionListenerResponseHandler[AspenWakeResponse](woken, in => new AspenWakeResponse(in),
          TransportResponseHandler.TRANSPORT_WORKER))
      ExceptionsHelper.unwrapCause(intercept[Exception](woken.actionGet(timeout))) shouldBe
        a[ShardNotInPrimaryModeException]

  atest("a separated index idles, and its replica's search finds the writes"):
    val copies = Seq("index", "index", "search")
    withAspenCluster(3, nodeSettings = i => Settings.builder().put("aspen.node.copies", copies(i)).build()): cluster =>
      create(cluster, "aspen", aspenIndex(1, "index.aspen.primary_searchable" -> "false",
        "index.search.idle.after" -> "1s"))
      val (primary, replicas) = awaitHeld(cluster, "aspen")
      replicas shouldBe Seq(2)
      putHeldBack(cluster, "aspen", primary, "a")
      foundOn(cluster, 2, "aspen", "a") shouldBe 1

  atest("the primary relocated from an idle group: a search finds the writes"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", idling(1))
      val (primary, replicas) = awaitHeld(cluster, "aspen")
      putHeldBack(cluster, "aspen", primary, "a")
      val target = cluster.running.find(n => n != primary && n != replicas.head).get
      move(cluster, "aspen", 0, primary, target)
      waitForSettled(cluster, "aspen")
      primaryNode(cluster, "aspen") shouldBe target
      put(cluster, "aspen", "b")
      foundOn(cluster, replicas.head, "aspen", "a") shouldBe 1
      foundOn(cluster, replicas.head, "aspen", "b") shouldBe 1

  atest("Review Focus 1: the primary's node lost while the group idles: a search finds every acknowledged write"):
    withAspenCluster(3): cluster =>
      create(cluster, "aspen", idling(1))
      val (primary, _) = awaitHeld(cluster, "aspen")
      put(cluster, "aspen", "a")
      putHeldBack(cluster, "aspen", primary, "b")
      cluster.crashNode(primary)
      waitForSettled(cluster, "aspen")
      primaryNode(cluster, "aspen") should not be primary
      val replica = replicaNodes(cluster, "aspen").head
      for id <- Seq("seed", "a", "b") do
        withClue(s"$id: "):
          foundOn(cluster, replica, "aspen", id) shouldBe 1
      succeed

  atest("Review Focus 2: ten searches at once on a held replica all find the writes"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", idling(1))
      val (primary, replicas) = awaitHeld(cluster, "aspen")
      putHeldBack(cluster, "aspen", primary, "a")
      val searches = Seq.fill(10)(startSearch(cluster, replicas.head, "aspen", "a"))
      searches.map(hits) shouldBe Seq.fill(10)(1L)

  atest("Review Focus 3: deleting an index whose replica's wake keeps failing completes"):
    withAspenCluster(2): cluster =>
      val index = "aspen-wakes-failing-deleted"
      create(cluster, index, idling(1))
      val (primary, replicas) = awaitHeld(cluster, index)
      putHeldBack(cluster, index, primary, "a")
      TransportAspenWakeAction.failing.add(index)
      try
        val search = startSearch(cluster, replicas.head, index, "a")
        Thread.sleep(1500)
        search.isDone shouldBe false
        cluster.client(cluster.master).admin().indices().prepareDelete(index).get(timeout).isAcknowledged shouldBe true
        // Failed or not, it ends
        Try(search.actionGet(timeout))
        search.isDone shouldBe true
      finally TransportAspenWakeAction.failing.remove(index)

  atest("Review Focus 4: an explicit refresh interval set on an idle group resumes its refreshes"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", idling(1))
      val (primary, replicas) = awaitHeld(cluster, "aspen")
      putHeldBack(cluster, "aspen", primary, "a")
      cluster.client(cluster.master).admin().indices().prepareUpdateSettings("aspen")
        .setSettings(Settings.builder().put("index.refresh_interval", "1s")).get(timeout)
      eventually(10.seconds)(shownByEngine(cluster, replicas.head, "aspen", "a")) shouldBe true
      // And they go on, unsearched
      put(cluster, "aspen", "b")
      eventually(10.seconds)(shownByEngine(cluster, replicas.head, "aspen", "b")) shouldBe true

  atest("Review Focus 5: with index.search.idle.after 0, each search finds what was written before it"):
    withAspenCluster(2): cluster =>
      create(cluster, "aspen", aspenIndex(1, "index.number_of_replicas" -> "1", "index.search.idle.after" -> "0"))
      val replica = replicaNodes(cluster, "aspen").head
      val shard = shardOn(cluster, replica, "aspen")
      val engine = searchEngineOn(cluster, replica, "aspen")
      // Why the replica's next search is to wait for something: it is held, or was told of a point it does not show. A
      // refresh pending with neither could only be left over from an earlier round
      def behind: Boolean = engine.held || engine.announcementUnshown
      for i <- 0 until 5 do
        withClue(s"a$i: "):
          // Nothing is left of the round before (a search clears it), so what is pending next comes from this write
          eventually(30.seconds):
            foundOn(cluster, replica, "aspen", "none") == 0 && !shard.hasRefreshPending && !behind
          .shouldBe(true)
          put(cluster, "aspen", s"a$i")
          // The primary's next scheduled refresh asks the replica to be held back, and publishes
          eventually(30.seconds)(shard.hasRefreshPending && behind) shouldBe true
          foundOn(cluster, replica, "aspen", s"a$i") shouldBe 1
      succeed
