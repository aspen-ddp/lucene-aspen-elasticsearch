package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.AspenClusterOps.*
import io.github.aspen_ddp.lucene.{AspenIndex, NoSuchIndex}
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.common.settings.Settings

import scala.concurrent.Await
import scala.util.{Failure, Try}

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A node's cluster applier thread never waits on Aspen: shards' directories are opened in the background and first
  * used by their recoveries (docs/superpowers/specs/2026-12-18-applier-and-restore-design.md)
  */
class AspenApplierSuite extends AspenElasticsearchSuite:
  /** Runs `body` and returns how long it took */
  private def timed[T](body: => T): (T, FiniteDuration) =
    val start = System.nanoTime()
    val r = body
    (r, (System.nanoTime() - start).nanos)

  atest("no cluster applier thread reaches Aspen through a shard's directory"):
    withAspenCluster(2): cluster =>
      val system = cluster.systemId.get
      create(cluster, "applier", aspenIndex(3))
      indexDocs(cluster, "applier", 0 until 50)
      count(cluster, "applier") shouldBe 50
      val data = cluster.running.find(_ != cluster.master).get
      cluster.stopNode(data)
      cluster.startNode(data)
      cluster.waitForGreen("applier")
      count(cluster, "applier") shouldBe 50
      cluster.client(cluster.master).admin().indices().prepareDelete("applier").get()
      TestAspenSystems.applierAspenCalls(system) shouldBe empty

  atest("a node given many Aspen shards while opens hang keeps applying cluster states"):
    // The hung opens hold their recoveries, and so the node's initial-primary recovery slots: raised here, so the plain
    // index measures the applier, not that throttle
    val slots = Settings.builder().put("cluster.routing.allocation.node_initial_primaries_recoveries", 100).build()
    withAspenCluster(2, settings = slots): cluster =>
      val system = cluster.systemId.get
      val gate = TestAspenSystems.holdOpens(system)
      // Not waited for: its response waits for the shards, which the gate holds
      val many = cluster.client(cluster.master).admin().indices().prepareCreate("many").setSettings(aspenIndex(20))
        .execute()
      try
        val (_, took) = timed:
          cluster.client(cluster.master).admin().indices().prepareCreate("plain")
            .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
            .get()
          cluster.waitForGreen("plain", 10.seconds)
        took should be < 10.seconds
        cluster.state(cluster.master).nodes.size shouldBe 2
        val (_, statsTook) = timed(cluster.client(cluster.master).admin().indices().prepareStats("many").get())
        statsTook should be < 2.seconds
        // What _cat/shards reads: the cluster state, and every shard's stats with all their metrics
        val (_, catTook) = timed:
          cluster.client(cluster.master).admin().cluster().prepareState(TestCluster.timeValue(TestCluster.Timeout))
            .get()
          cluster.client(cluster.master).admin().indices().prepareStats("many").all().get()
        catTook should be < 2.seconds
      finally gate.release()
      many.get()
      cluster.waitForGreen("many", 60.seconds)
      TestAspenSystems.applierAspenCalls(system) shouldBe empty

  atest("a failed open fails the shard, and its allocation is retried"):
    withAspenCluster(2): cluster =>
      TestAspenSystems.failOpens(cluster.systemId.get, 2)
      val failed = watchFailedAllocations(cluster, "retried")
      cluster.client(cluster.master).admin().indices().prepareCreate("retried").setSettings(aspenIndex(1)).get()
      cluster.waitForGreen("retried", 30.seconds)
      waitForSettled(cluster, "retried")
      failed.asScala.toSeq should not be empty
      shardsOf(cluster, "retried").foreach(s => assert(s.started, s"$s"))
      indexDocs(cluster, "retried", 0 until 3)
      count(cluster, "retried") shouldBe 3

  atest("an index deleted while its shard's open hangs leaves no Aspen index behind once the open goes on"):
    withAspenCluster(2): cluster =>
      val system = cluster.systemId.get
      val gate = TestAspenSystems.holdOpens(system)
      try
        cluster.client(cluster.master).admin().indices().prepareCreate("gone").setSettings(aspenIndex(1)).execute()
        val deadline = 30.seconds.fromNow
        while !Try(shardsOf(cluster, "gone")).toOption.exists(_.exists(_.initializing)) && deadline.hasTimeLeft() do
          Thread.sleep(50)
        // The shard's recovery is under way, waiting for the held open (and holding a reference to its store)
        Thread.sleep(1000)
        val uuid = cluster.indexUUID("gone")
        cluster.client(cluster.master).admin().indices().prepareDelete("gone").get()
        val cleaned = 30.seconds.fromNow
        while AspenDeletions.get(cluster.state(cluster.master).metadata.getProject(ProjectId.DEFAULT)).pending
            .nonEmpty && cleaned.hasTimeLeft() do
          Thread.sleep(100)
        gate.release()
        // The open goes on now: it must not create the deleted index's Aspen index
        Thread.sleep(3000)
        val sys = TestAspenSystems.get(system)
        Try(Await.result(AspenIndex.open(sys.client, AspenDirectoryFactory.indexName(uuid, 0), sys.options)(
          using sys.executionContext), 30.seconds)) match
          case Failure(_: NoSuchIndex) => succeed
          case other => fail(s"the deleted index's Aspen index exists after its shard's open went on: $other")
      finally gate.release()
