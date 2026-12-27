package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import org.elasticsearch.client.internal.Client
import org.elasticsearch.cluster.ClusterState
import org.elasticsearch.cluster.metadata.ProjectId
import org.elasticsearch.cluster.service.ClusterService
import org.elasticsearch.cluster.health.ClusterHealthStatus
import org.elasticsearch.common.Priority
import org.elasticsearch.common.logging.LogConfigurator
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.{IOUtils, TimeValue}
import org.elasticsearch.index.shard.ShardId
import org.elasticsearch.node.MockNode
import org.elasticsearch.plugins.Plugin
import org.elasticsearch.test.MockHttpTransport
import org.elasticsearch.transport.netty4.Netty4Plugin

import java.net.{InetAddress, ServerSocket}
import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Random, Try}

/** A cluster of Elasticsearch nodes in this JVM. `ESIntegTestCase`'s `InternalTestCluster` cannot run outside
  * Elasticsearch's randomized runner, so this starts `MockNode`s itself. Every node is master-eligible and a data node,
  * with the plugins `AspenPlugin` (or `TestAspenPlugin`, over an in-memory Aspen system), `Netty4Plugin`
  * (Elasticsearch's own transport) and `MockHttpTransport.TestPlugin` (no HTTP server). Each node has a fixed transport
  * port, chosen free at construction and kept across restarts, so `discovery.seed_hosts` lists every node's address.
  * Node `i` is named `node-<i>`, its home is `baseDir/node-<i>` and its data path
  * `baseDir/node-<i>/data`, so a restarted node keeps its name, node id and data.
  *
  * The randomized runner is left off the test classpath (see `build.sbt`): with it there, Elasticsearch's `Randomness`
  * fails on every node thread. `log4j2-test.properties` drops the few warnings every node start logs.
  *
  * With `aspen.cluster_state.enabled` in `settings`, no node has `cluster.initial_master_nodes`: the cluster is formed
  * through its term record in Aspen.
  *
  * The constructor starts all nodes and waits until they form a cluster. The calls block: in an
  * `AspenElasticsearchSuite` they run inside `blockingly`, and `close` too
  *
  * @param settings added to every node's settings
  * @param nodeSettings node `i`'s own settings, added last (read again at each start, so a restart can change them)
  * @param plugins added to every node's plugins
  * @param systemId the in-memory Aspen system (`TestAspenSystems`) the nodes use: then they run `TestAspenPlugin`
  *                 instead of `AspenPlugin`, with the Aspen node settings pointing at it. Without one, nodes have no
  *                 Aspen client
  * @param firstNodes how many nodes the constructor starts, the first ones; `startNode` starts the others
  * @param await whether the constructor waits for a cluster of them (`awaitCluster`)
  * @param seeds the nodes whose addresses are node `i`'s `discovery.seed_hosts`
  */
final class TestCluster(dataNodes: Int, baseDir: Path, settings: Settings = Settings.EMPTY,
                        nodeSettings: Int => Settings = _ => Settings.EMPTY,
                        plugins: Seq[Class[? <: Plugin]] = Seq.empty,
                        val systemId: Option[String] = None,
                        firstNodes: Option[Int] = None, await: Boolean = true,
                        seeds: Option[Int => Seq[Int]] = None)
    extends AutoCloseable:
  require(dataNodes > 0, s"dataNodes ($dataNodes) must be positive")

  val clusterName: String = s"aspen-test-${UUID.randomUUID()}"

  /** The group of every thread the nodes start, themselves or through others: a thread belongs to its creator's */
  private val threads = TestCluster.NodeThreads(clusterName)

  private val ports: IndexedSeq[Int] = TestCluster.freePorts(dataNodes)
  private val nodes: Array[Option[MockNode]] = Array.fill(dataNodes)(None)
  private val first: Range = 0 until firstNodes.getOrElse(dataNodes)

  try
    inParallel(first.map(i => () => launch(i, bootstrap = i == 0)))
    if await then
      awaitCluster()
  catch
    case e: Throwable =>
      Try(close())
      throw e

  def nodeName(i: Int): String = s"node-$i"

  /** Node `i`'s transport address, whether it is running or not */
  def address(i: Int): String = s"${TestCluster.Host}:${ports(i)}"

  /** Node `i`, which must be running */
  def node(i: Int): MockNode = nodes(i).getOrElse(throw new IllegalStateException(s"${nodeName(i)} is not running"))

  def isRunning(i: Int): Boolean = nodes(i).nonEmpty

  /** The indices of the running nodes */
  def running: Seq[Int] = nodes.indices.filter(isRunning)

  /** A client of node `i`, which must be running */
  def client(i: Int = 0): Client = node(i).client()

  /** The root of `fs` snapshot repositories, shared by every node (`path.repo`) */
  def repoPath: Path = baseDir.resolve("repo")

  /** What escaped a thread of a node so far, and would have ended its process: Elasticsearch's handler of uncaught
    * exceptions exits on an `Error`, and some of its code rethrows one that it caught, or found as a cause, on a new
    * thread (`ExceptionsHelper.maybeDieOnAnotherThread`)
    */
  def fatalErrors: Seq[Throwable] = threads.fatal.asScala.toSeq

  /** Node `i`'s applied cluster state */
  def state(i: Int = running.head): ClusterState = clusterService(i).state()

  /** Node `i`'s `ClusterService`; it must be running */
  def clusterService(i: Int): ClusterService = node(i).injector().getInstance(classOf[ClusterService])

  /** Node `i`'s node id */
  def nodeId(i: Int): String = clusterService(i).localNode().getId

  /** The index of the node holding `index`'s primary of `shard` */
  def nodeOf(index: String, shard: Int): Int =
    val id = state().routingTable(ProjectId.DEFAULT).index(index).shard(shard).primaryShard.currentNodeId
    running.find(nodeId(_) == id).getOrElse(throw new AssertionError(s"$index[$shard] is on no running node ($id)"))

  /** The index of the elected master */
  def master: Int =
    val id = state().nodes.getMasterNodeId
    running.find(nodeId(_) == id).getOrElse(throw new AssertionError(s"No running node is master ($id)"))

  /** `index`'s UUID */
  def indexUUID(index: String): String = state().metadata.getProject(ProjectId.DEFAULT).index(index).getIndexUUID

  /** The local paths node `i` keeps for `index`'s `shard` */
  def shardPaths(i: Int, index: String, shard: Int): Seq[Path] =
    val shardId = new ShardId(state().metadata.getProject(ProjectId.DEFAULT).index(index).getIndex, shard)
    node(i).getNodeEnvironment.availableShardPaths(shardId).toSeq

  /** Node `i` dies, as a crashed process would: nothing of it reaches Aspen any more, so it writes, renews and releases
    * nothing there (see `TestAspenSystems.crash`), and its shards' `write.lock` fences stay held until their leases
    * expire; then the node is closed and, with `await`, dropped by the rest of the cluster. A dead process
    * also holds no local file: once the node is closed, its directories' mirrors are closed as its exit would
    * (`TestAspenSystems.CrashableDirectory.exit`), so the node can start again on its data path. Unlike a real crash,
    * that close deletes the mirrors' in-flight partial downloads; lucene-aspen's tests and the real-system restart
    * cover those
    */
  def crashNode(i: Int, await: Boolean = true): Unit =
    node(i)
    val crashed = systemId.toSeq.flatMap(id => TestAspenSystems.crash(id, nodeName(i)))
    try stopNode(i, await)
    finally crashed.foreach(_.exit())

  /** Every running node dies at once, as `crashNode` has one die: none reaches Aspen any more before the first is
    * closed
    */
  def crashAll(): Unit =
    val all = running
    for id <- systemId; i <- all do
      TestAspenSystems.link(id, nodeName(i)).foreach(_.cut())
    val crashed = all.flatMap(i => systemId.toSeq.flatMap(id => TestAspenSystems.crash(id, nodeName(i))))
    try close()
    finally crashed.foreach(_.exit())

  /** Waits until `index` is green, failing after `timeout` */
  def waitForGreen(index: String, timeout: FiniteDuration = TestCluster.Timeout): Unit =
    waitForStatus(index, ClusterHealthStatus.GREEN, timeout)

  /** Waits until `index` has at least `status`, failing after `timeout` */
  def waitForStatus(index: String, status: ClusterHealthStatus, timeout: FiniteDuration = TestCluster.Timeout): Unit =
    val health = client(running.head).admin().cluster().prepareHealth(TestCluster.timeValue(timeout), index)
      .setWaitForStatus(status)
      .setWaitForEvents(Priority.LANGUID)
      .setTimeout(TestCluster.timeValue(timeout))
      .get()
    if health.isTimedOut then
      throw new AssertionError(s"$index did not reach $status within $timeout: it is ${health.getStatus}, " +
        s"${health.getUnassignedShards} unassigned, ${health.getInitializingShards} initializing")

  /** Closes node `i` cleanly and, with `await`, waits until the rest of the cluster has dropped it. Without `await`
    * for a stop that may leave no majority of the voting configuration, as then no master is elected until the node
    * is back
    */
  def stopNode(i: Int, await: Boolean = true): Unit =
    val n = node(i)
    TestCluster.closeNode(n)
    // Tracked until it has closed, so a node that failed to close is still closed by `close`
    synchronized:
      nodes(i) = None
    if await && running.nonEmpty then
      awaitCluster()

  /** Starts node `i` again, with its name, port and data path, and, with `await`, waits until it has joined the cluster
    */
  def startNode(i: Int, await: Boolean = true): Unit =
    startNodes(Seq(i), await)

  /** Starts `nodes` together, as `startNode` does */
  def startNodes(nodes: Seq[Int], await: Boolean = true): Unit =
    nodes.foreach(i => require(!isRunning(i), s"${nodeName(i)} is already running"))
    inParallel(nodes.map(i => () => launch(i, bootstrap = false)))
    if await then
      awaitCluster()

  /** Deletes the home of node `i`, which must be stopped, data path included: started again, it is a new machine's
    * node, with a new node ID
    */
  def wipeNode(i: Int): Unit =
    require(!isRunning(i), s"${nodeName(i)} is running")
    IOUtils.rm(home(i))

  /** Closes every running node. `baseDir` is the caller's (`withCluster`'s) */
  override def close(): Unit =
    val open = running.map: i =>
      val n = nodes(i).get
      nodes(i) = None
      n
    inParallel(open.map(n => () => TestCluster.closeNode(n)))

  private def inParallel(tasks: Seq[() => Unit]): Unit = TestCluster.inParallel(threads, tasks)

  /** Node `i`'s home, which holds its data path */
  def home(i: Int): Path = baseDir.resolve(nodeName(i))

  /** Node `i`'s settings. `bootstrap`: it bootstraps the cluster, its first voting configuration being the first nodes.
    * As `InternalTestCluster` does, only one node has `cluster.initial_master_nodes`, so the first election has a
    * single candidate (several candidates starting together collide, each warning that its publication failed)
    */
  private def settingsOf(i: Int, bootstrap: Boolean): Settings =
    val home = this.home(i)
    // In the mode, the term record elects the first master
    val bootstraps = bootstrap && !AspenNodeSettings.ClusterStateEnabled.get(settings)
    Settings.builder()
      .put("cluster.name", clusterName)
      .put("node.name", nodeName(i))
      .put("path.home", home.toString)
      .put("path.data", home.resolve("data").toString)
      .put("network.host", TestCluster.Host)
      .put("transport.port", ports(i))
      .putList("discovery.seed_hosts", seeds.fold(ports.indices: Seq[Int])(_(i)).map(address)*)
      .putList("cluster.initial_master_nodes",
        (if bootstraps then first.map(nodeName) else Seq.empty).asJava)
      .put("discovery.find_peers_interval", "100ms")
      .put("cluster.routing.allocation.disk.threshold_enabled", false)
      // Every node shares one file system snapshot repository root
      .put("path.repo", repoPath.toString)
      .put("indices.store.delete.shard.timeout", "1s")
      .put(aspenSettings)
      .put(settings)
      .put(nodeSettings(i))
      .build()

  /** The Aspen node settings over `systemId`'s in-memory system; none without one */
  private def aspenSettings: Settings =
    systemId.fold(Settings.EMPTY): id =>
      val config = TestAspenSystems.get(id).config
      Settings.builder()
        // Any non-empty value: TestAspenPlugin ignores it, but AspenPlugin connects only when it is set
        .put(AspenNodeSettings.ClientConfig.getKey, "in-memory")
        .put(AspenNodeSettings.MetadataAllocator.getKey, TestCluster.allocatorSetting(config.metadataAllocator))
        .put(AspenNodeSettings.ContentAllocator.getKey, TestCluster.allocatorSetting(config.contentAllocator))
        .put(AspenNodeSettings.ChunkSize.getKey, s"${config.chunkSize}b")
        .put(TestAspenPlugin.SystemSetting.getKey, id)
        .build()

  private def launch(i: Int, bootstrap: Boolean): Unit =
    TestCluster.Timeout // initializes the companion, and so Elasticsearch's logging, before the first node
    Files.createDirectories(home(i))
    val aspenPlugin = if systemId.isDefined then classOf[TestAspenPlugin] else classOf[AspenPlugin]
    val n = new MockNode(settingsOf(i, bootstrap), ((aspenPlugin +: TestCluster.Plugins) ++ plugins).asJava)
    try
      n.start()
    catch
      case e: Throwable =>
        Try(n.close())
        throw e
    synchronized:
      nodes(i) = Some(n)

  /** Waits until every running node is in the cluster, with an elected master, failing after `timeout` */
  def awaitCluster(timeout: FiniteDuration = TestCluster.Timeout): Unit =
    val expected = running.size
    val health = client(running.head).admin().cluster().prepareHealth(TestCluster.timeValue(timeout))
      .setWaitForNodes(expected.toString)
      .setWaitForEvents(Priority.LANGUID)
      .setTimeout(TestCluster.timeValue(timeout))
      .get()
    if health.isTimedOut then
      throw new AssertionError(s"The cluster did not reach $expected nodes within $timeout: it has " +
        s"${health.getNumberOfNodes}")

object TestCluster:
  // Elasticsearch's logging facade has no provider until one is installed: ESTestCase's static initializer installs it,
  // and these tests run outside ESTestCase. Log4j itself is configured by log4j2-test.properties
  LogConfigurator.configureESLogging()

  /** How long the cluster waits for nodes and health by default */
  val Timeout: FiniteDuration = 30.seconds

  private val Host = "127.0.0.1"

  private val Plugins: Seq[Class[? <: Plugin]] = Seq(classOf[Netty4Plugin], classOf[MockHttpTransport.TestPlugin])

  /** An allocator as the `aspen.index.*` settings write it */
  def allocatorSetting(id: ObjectAllocatorId): String = id match
    case PoolObjectAllocatorId(pool) => s"pool:${pool.uuid}"
    case GroupObjectAllocatorId(group) => s"group:${group.uuid}"

  def timeValue(d: FiniteDuration): TimeValue = TimeValue.timeValueMillis(d.toMillis)

  // Below the ports the system gives to outgoing connections, which could take one before its node binds it. From a
  // random one on, for the clusters of other processes
  private val PortRange = 10000 until 32000
  private val nextPort = AtomicInteger(Random.nextInt(PortRange.size))

  /** Ports free now, that no other cluster in this JVM is given */
  private def freePorts(n: Int): IndexedSeq[Int] =
    def free(port: Int): Boolean = Try(new ServerSocket(port, 1, InetAddress.getByName(Host)).close()).isSuccess
    Iterator.continually(PortRange(Math.floorMod(nextPort.getAndIncrement(), PortRange.size))).filter(free).take(n)
      .toIndexedSeq

  private def closeNode(n: MockNode): Unit =
    n.close()
    if !n.awaitClose(Timeout.toSeconds, TimeUnit.SECONDS) then
      throw new AssertionError(s"${n.settings().get("node.name")} did not close within $Timeout")

  /** The threads of a cluster's nodes, recording the `Error`s that nothing caught */
  private final class NodeThreads(name: String) extends ThreadGroup(name):
    val fatal = ConcurrentLinkedQueue[Throwable]()

    override def uncaughtException(t: Thread, e: Throwable): Unit =
      if e.isInstanceOf[Error] then
        fatal.add(e)
      super.uncaughtException(t, e)

  /** Runs `tasks` in parallel threads of `group` (a node's start blocks until it joins a cluster, which needs the
    * others), rethrowing the first failure, with the others suppressed
    */
  private def inParallel(group: ThreadGroup, tasks: Seq[() => Unit]): Unit =
    val failures = ConcurrentLinkedQueue[Throwable]()
    val threads = tasks.zipWithIndex.map: (task, i) =>
      val run: Runnable = () =>
        try task()
        catch case e: Throwable => failures.add(e)
      val t = new Thread(group, run, s"test-cluster-$i")
      t.start()
      t
    threads.foreach(_.join())
    if !failures.isEmpty then
      val first = failures.poll()
      failures.forEach(first.addSuppressed)
      throw first
