package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.lucene.{AspenDirectory, DirectoryOptions, IndexConfig}
import org.apache.lucene.store.{Directory, FilterDirectory, IOContext, IndexInput, IndexOutput, Lock}
import org.elasticsearch.cluster.service.ClusterApplierService
import org.elasticsearch.common.settings.{Setting, Settings}
import org.elasticsearch.env.Environment
import org.elasticsearch.node.Node

import java.io.IOException
import java.util.UUID
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** `AspenPlugin` for in-process test clusters: a node's `AspenNode` is built over the in-memory Aspen system that the
  * node setting `aspen.test.system` names in `TestAspenSystems`, instead of a client opened from
  * `aspen.client.config`. That setting must still be non-empty (any value) for the plugin to connect at all, and the
  * `aspen.index.*` allocator settings must parse: `TestCluster` sets them. The index configuration and options come
  * from the registry, with leases naming the node's id, and the node's block cache and warming limits (its
  * `aspen.cache.*` and `aspen.prewarm.*` settings), and on a hot node its shards' mirror. Releasing a node never shuts
  * down the shared client.
  *
  * Each shard's `AspenDirectory` is wrapped in a `TestAspenSystems.CrashableDirectory`, registered under the system
  * and the node's name, so a test can make the node behave as a crashed process (`TestAspenSystems.crash`)
  */
class TestAspenPlugin(nodeSettings: Settings) extends AspenPlugin(nodeSettings):
  override def getSettings: java.util.List[Setting[?]] =
    (super.getSettings.asScala.toSeq :+ TestAspenPlugin.SystemSetting).asJava

  override protected def newAspenNode(settings: Settings, environment: Environment, nodeId: String): Option[AspenNode] =
    val systemId = TestAspenPlugin.SystemSetting.get(settings)
    TestAspenSystems.beforeConnect(systemId, Node.NODE_NAME_SETTING.get(settings))
    val system = TestAspenSystems.get(systemId)
    val node = nodeDirectoryOptions(nodeId)
    val link = TestAspenSystems.connect(systemId, Node.NODE_NAME_SETTING.get(settings))
    Some(new AspenNode(link.client, system.config,
      system.options.copy(holder = nodeId, blockCache = node.blockCache, prewarm = node.prewarm),
      mirror = nodeMirrorOptions)(using system.executionContext))

  override protected def aspenOpenDirectory(node: AspenNode, name: String, options: DirectoryOptions,
                                            mayCreate: () => Boolean): Future[Directory] =
    val systemId = TestAspenPlugin.SystemSetting.get(nodeSettings)
    val nodeName = Node.NODE_NAME_SETTING.get(nodeSettings)
    TestAspenSystems.noteApplier(systemId, s"open of $name")
    given ExecutionContext = node.executionContext
    TestAspenSystems.beforeOpen(systemId, nodeName, name)
      .flatMap(_ => super.aspenOpenDirectory(node, name, options, mayCreate))
      .map(TestAspenSystems.track(systemId, nodeName, _))

  override protected def aspenRetryFloor: FiniteDuration = 200.millis

  override protected def aspenConnectWait: FiniteDuration = 10.seconds

object TestAspenPlugin:
  /** The id, in `TestAspenSystems`, of the in-memory Aspen system the node uses */
  val SystemSetting: Setting[String] = Setting.simpleString("aspen.test.system", Setting.Property.NodeScope)

/** The in-memory Aspen systems test clusters' nodes use, by id: global, as each node's plugin is instantiated by
  * Elasticsearch and finds its system only through its settings
  */
object TestAspenSystems:
  /** A registered system: its client, the configuration of shard indexes created in it, the directories' options
    * (`holder` is replaced by each node's id), and the `ExecutionContext` of the nodes' directories
    */
  final case class System(client: AspenClient, config: IndexConfig, options: DirectoryOptions,
                          executionContext: ExecutionContext)

  private val systems = new ConcurrentHashMap[String, System]()

  /** Registers a system, returning its id for `aspen.test.system`. The directories run on `ec`: in an
    * `AspenElasticsearchSuite`, the suite's `executionContext`, the one the in-memory system itself runs on
    */
  def register(client: AspenClient, config: IndexConfig, options: DirectoryOptions)(using ec: ExecutionContext)
      : String =
    val id = UUID.randomUUID().toString
    systems.put(id, System(client, config, options, ec))
    id

  def get(id: String): System =
    val s = systems.get(id)
    if s == null then
      throw new IllegalStateException(s"No in-memory Aspen system registered as \"$id\"")
    s

  /** Forgets a system, and the directories its nodes opened, once its cluster is closed */
  def unregister(id: String): Unit =
    systems.remove(id)
    directories.keySet.removeIf(_._1 == id)
    lockWaits.keySet.removeIf(_._1 == id)
    gates.keySet.removeIf(_._1 == id)
    failedReleases.keySet.removeIf(_._1 == id)
    writeLocks.remove(id)
    applierCalls.remove(id)
    openGates.remove(id)
    openFailures.remove(id)
    outputFailures.remove(id)
    nodeOpenFailures.keySet.removeIf(_._1 == id)
    unreachable.remove(id)
    links.keySet.removeIf(_._1 == id)
    transactionGates.keySet.removeIf(_._1 == id)
    refusedConnections.keySet.removeIf(_._1 == id)

  /** The systems nodes cannot connect to now */
  private val unreachable = ConcurrentHashMap.newKeySet[String]()

  /** The connection attempts that failed so, by system id and node name */
  private val refusedConnections =
    new ConcurrentHashMap[(String, String), java.util.concurrent.atomic.AtomicInteger]()

  /** Whether nodes that are not connected to system `systemId` yet can connect to it. Those that are stay connected: to
    * cut them off, silence the network
    */
  def setReachable(systemId: String, reachable: Boolean): Unit =
    if reachable then unreachable.remove(systemId) else unreachable.add(systemId)

  /** How many attempts of node `nodeName` to connect to system `systemId` were refused */
  def connectionsRefused(systemId: String, nodeName: String): Int =
    Option(refusedConnections.get((systemId, nodeName))).fold(0)(_.get)

  private[elasticsearch] def beforeConnect(systemId: String, nodeName: String): Unit =
    if unreachable.contains(systemId) then
      refusedConnections.computeIfAbsent((systemId, nodeName), _ => new java.util.concurrent.atomic.AtomicInteger())
        .incrementAndGet()
      throw new IOException("simulated: Aspen is unreachable")

  /** The nodes' links to Aspen, each the node's last, by system id and node name */
  private val links = new ConcurrentHashMap[(String, String), NodeLink]()

  /** What each transaction of a node waits for (`NodeLink.beforeTransaction`), by system id and node name */
  private val transactionGates = new ConcurrentHashMap[(String, String), () => Future[Unit]]()

  /** Has every transaction of node `nodeName` of system `systemId` wait for `gate`, once the node starts */
  def beforeTransactions(systemId: String, nodeName: String)(gate: () => Future[Unit]): Unit =
    transactionGates.put((systemId, nodeName), gate): Unit

  private[elasticsearch] def connect(systemId: String, nodeName: String): NodeLink =
    val system = get(systemId)
    val link = NodeLink(system.client)(using system.executionContext)
    Option(transactionGates.get((systemId, nodeName))).foreach(link.beforeTransaction = _)
    links.put((systemId, nodeName), link)
    link

  /** The link to Aspen of node `nodeName` of system `systemId`, if it has connected */
  def link(systemId: String, nodeName: String): Option[NodeLink] = Option(links.get((systemId, nodeName)))

  /** What reached Aspen on a cluster applier thread, by system id: each a description and the thread's name */
  private val applierCalls = new ConcurrentHashMap[String, ConcurrentLinkedQueue[String]]()

  /** Records `what` if the current thread is a cluster applier thread */
  def noteApplier(systemId: String, what: String): Unit =
    val thread = Thread.currentThread.getName
    if thread.contains(ClusterApplierService.CLUSTER_UPDATE_THREAD_NAME) then
      applierCalls.computeIfAbsent(systemId, _ => new ConcurrentLinkedQueue()).add(s"$what on $thread")

  /** Every call that reached Aspen, through a node's directory or a shard's open, on a cluster applier thread */
  def applierAspenCalls(systemId: String): Seq[String] =
    Option(applierCalls.get(systemId)).map(_.asScala.toSeq).getOrElse(Seq.empty)

  /** Holds every shard open of a system until `release` (or `limit`, so a failing test never blocks for good) */
  final class OpenGate(limit: FiniteDuration = 120.seconds):
    private val released = new CountDownLatch(1)
    def release(): Unit = released.countDown()
    private[TestAspenSystems] def await(): Unit = released.await(limit.toMillis, TimeUnit.MILLISECONDS)

  private val openGates = new ConcurrentHashMap[String, OpenGate]()
  private val openFailures = new ConcurrentHashMap[String, java.util.concurrent.atomic.AtomicInteger]()

  /** Holds every shard open of system `systemId` from now on, until the gate is released */
  def holdOpens(systemId: String): OpenGate =
    val gate = new OpenGate()
    openGates.put(systemId, gate)
    gate

  /** Fails the next `times` shard opens of system `systemId` with `IOException("simulated open failure")` */
  def failOpens(systemId: String, times: Int): Unit =
    openFailures.put(systemId, new java.util.concurrent.atomic.AtomicInteger(times))

  private val nodeOpenFailures =
    new ConcurrentHashMap[(String, String), java.util.concurrent.atomic.AtomicInteger]()

  /** Fails the next `times` shard opens on node `nodeName` of system `systemId`, as `failOpens` does: Aspen
    * unreachable from that node only
    */
  def failOpensOn(systemId: String, nodeName: String, times: Int): Unit =
    nodeOpenFailures.put((systemId, nodeName), new java.util.concurrent.atomic.AtomicInteger(times))

  /** A failure of one file's creation: the first segment file created after `left` others, in a shard index not among
    * `except`
    */
  private final case class OutputFailure(except: Set[String], left: java.util.concurrent.atomic.AtomicInteger)

  private val outputFailures = new ConcurrentHashMap[String, OutputFailure]()

  /** Fails, once, the creation of a segment file (`_...`) through any node of system `systemId`, after `after` were
    * created, counting only the Aspen indexes not named in `except`: a copy of shards failing midway
    */
  def failOutput(systemId: String, except: Set[String], after: Int): Unit =
    outputFailures.put(systemId, OutputFailure(except, new java.util.concurrent.atomic.AtomicInteger(after))): Unit

  /** Whether the failure `failOutput` asked for has happened */
  def outputFailed(systemId: String): Boolean =
    Option(outputFailures.get(systemId)).exists(_.left.get < 0)

  private def beforeOutput(systemId: String, index: String, name: String): Unit =
    val failure = outputFailures.get(systemId)
    if failure != null && name.startsWith("_") && !failure.except(index) && failure.left.getAndDecrement() == 0 then
      throw new IOException(s"simulated failure creating $name in $index")

  /** Completes when a shard open on node `nodeName` of `systemId` may go on: at once, after its gate, or failed (see
    * `failOpens`, `failOpensOn`)
    */
  private[elasticsearch] def beforeOpen(systemId: String, nodeName: String, name: String): Future[Unit] =
    def fails(counter: java.util.concurrent.atomic.AtomicInteger): Boolean =
      counter != null && counter.getAndDecrement() > 0
    if fails(openFailures.get(systemId)) || fails(nodeOpenFailures.get((systemId, nodeName))) then
      Future.failed(new IOException(s"simulated open failure of $name"))
    else
      Option(openGates.get(systemId)) match
        case None => Future.unit
        case Some(gate) => Future(scala.concurrent.blocking(gate.await()))(using ExecutionContext.global)

  /** The message of the `IOException` a crashed node's directory fails every write with */
  val CrashedMessage = "simulated crash: this node's directory no longer writes"

  /** The directories nodes opened and have not closed, by system id and node name */
  private val directories = new ConcurrentHashMap[(String, String), ConcurrentLinkedQueue[CrashableDirectory]]()

  /** How long each `write.lock` taken through a node's directories took to obtain, by system id and node name */
  private val lockWaits = new ConcurrentHashMap[(String, String), ConcurrentLinkedQueue[FiniteDuration]]()

  /** Wraps the `AspenDirectory` a node's directory factory returned, and registers it under the node's name */
  def track(systemId: String, nodeName: String, dir: Directory): Directory =
    val aspen = dir match
      case d: AspenDirectory => d
      case other => throw new IllegalStateException(s"Expected an AspenDirectory, got ${other.getClass.getName}")
    val wrapped = new CrashableDirectory(aspen, (systemId, nodeName))
    directories.computeIfAbsent((systemId, nodeName), _ => new ConcurrentLinkedQueue()).add(wrapped)
    wrapped

  /** Makes node `nodeName` of system `systemId` behave, from now on, as a process that has died. Its link to Aspen is
    * cut (`NodeLink`), which also stops what does not go through its shards' directories: its translogs, and in the
    * cluster state mode the state's writer and lock and the heartbeats. And each of its open directories stops renewing
    * its leases, fails every write (so closing the node commits nothing; deletes are dropped silently), and no longer
    * releases anything on close (neither the directory nor a lock obtained through it). The `AspenDirectory`s are left
    * open, their `write.lock` fences held under leases that expire `leaseExpiry` after their last renewal. Directories
    * the node opens later (after a restart) are not affected. Returns the crashed directories
    */
  def crash(systemId: String, nodeName: String): Seq[CrashableDirectory] =
    link(systemId, nodeName).foreach(_.cut())
    val open = directories.remove((systemId, nodeName))
    if open == null then
      Seq.empty
    else
      val crashed = open.asScala.toSeq
      crashed.foreach(_.crash())
      crashed

  /** The directories node `nodeName` of system `systemId` has open (not closed, not crashed) */
  def openDirectories(systemId: String, nodeName: String): Seq[CrashableDirectory] =
    Option(directories.get((systemId, nodeName))).map(_.asScala.toSeq).getOrElse(Seq.empty)

  /** How long each `write.lock` node `nodeName` of `systemId` obtained took, oldest first */
  def writeLockWaits(systemId: String, nodeName: String): Seq[FiniteDuration] =
    Option(lockWaits.get((systemId, nodeName))).map(_.asScala.toSeq).getOrElse(Seq.empty)

  /** Holds up the next `write.lock` obtain through one node's directories, for a test to act while the node is about
    * to take the lock (`afterObtain` false: held before the obtain) or holds it (`afterObtain` true: held once it is
    * obtained, before `obtainLock` returns). `reached` counts down when the obtain is held; `open` lets it go on. Held
    * at most `limit`, so a test that fails never leaves a node's thread blocked for good
    */
  final class LockGate(val afterObtain: Boolean, limit: FiniteDuration = 60.seconds):
    val reached = new CountDownLatch(1)
    private val opened = new CountDownLatch(1)

    def open(): Unit = opened.countDown()

    /** Waits until an obtain is held, failing after `timeout` */
    def awaitReached(timeout: FiniteDuration): Unit =
      if !reached.await(timeout.toMillis, TimeUnit.MILLISECONDS) then
        throw new AssertionError(s"no write.lock obtain reached the gate within $timeout")

    private[TestAspenSystems] def hold(): Unit =
      reached.countDown()
      opened.await(limit.toMillis, TimeUnit.MILLISECONDS)

  /** One-shot gates on nodes' next `write.lock` obtain, by system id and node name */
  private val gates = new ConcurrentHashMap[(String, String), LockGate]()

  /** Holds up the next `write.lock` obtain through node `nodeName`'s directories (see `LockGate`) */
  def gateWriteLock(systemId: String, nodeName: String, afterObtain: Boolean): LockGate =
    val gate = new LockGate(afterObtain)
    gates.put((systemId, nodeName), gate)
    gate

  /** A `write.lock` obtained through a node's directory: `seq` orders it among the system's obtains, `token` is the
    * lock token it was taken with, `waited` how long the obtain took. Held until it is released through its `Lock` or
    * its directory closes (which releases a lock still held)
    */
  final class TrackedLock(val nodeName: String, val indexName: String, val seq: Long, val token: Long,
                          val waited: FiniteDuration, directory: CrashableDirectory):
    @volatile private[TestAspenSystems] var released = false
    def held: Boolean = !released && !directory.isClosed
    override def toString: String =
      s"write.lock #$seq of $indexName on $nodeName at token $token, after ${waited.toMillis} ms" +
        (if held then " (held)" else "")

  private val lockSeq = new java.util.concurrent.atomic.AtomicLong()

  /** Every `write.lock` obtained through a system's directories, by system id, oldest first */
  private val writeLocks = new ConcurrentHashMap[String, ConcurrentLinkedQueue[TrackedLock]]()

  /** Every `write.lock` of Aspen index `indexName` obtained so far through system `systemId`'s directories */
  def writeLocksOf(systemId: String, indexName: String): Seq[TrackedLock] =
    Option(writeLocks.get(systemId)).map(_.asScala.toSeq.filter(_.indexName == indexName)).getOrElse(Seq.empty)

  /** The sequence number the next `write.lock` obtained in any system gets: a test's mark between obtains */
  def nextLockSeq: Long = lockSeq.get() + 1

  /** How many more `write.lock` releases are to fail, by system id and node name */
  private val failedReleases = new ConcurrentHashMap[(String, String), java.util.concurrent.atomic.AtomicInteger]()

  /** Makes the next `times` releases of a `write.lock` obtained through node `nodeName`'s directories fail with an
    * `IOException`, through lucene-aspen's own hook (`AspenDirectory.beforeLockRelease`), so each leaves what a release
    * that never reached Aspen leaves: the directory no longer holds the lock, and its fence stays owned, unreleased,
    * by the directory's instance (which may take it again at once; others wait out its lease)
    */
  def failWriteLockReleases(systemId: String, nodeName: String, times: Int): Unit =
    failedReleases.put((systemId, nodeName), new java.util.concurrent.atomic.AtomicInteger(times)): Unit

  /** A node's directory: the `AspenDirectory` until `crash`, then a dead process's (see `TestAspenSystems.crash`) */
  final class CrashableDirectory(aspen: AspenDirectory, key: (String, String)) extends FilterDirectory(aspen):
    @volatile private var crashed = false

    @volatile private var closed = false

    /** Whether the directory was closed (not merely crashed) */
    def isClosed: Boolean = closed

    /** Whether `write.lock` was ever asked for through this directory (obtained or not) */
    @volatile var obtainedWriteLock = false

    /** The `AspenDirectory` it wraps, for its index name and lock token */
    def aspenDirectory: AspenDirectory = aspen

    private def note(what: String): Unit = noteApplier(key._1, s"$what on ${aspen.index.name}")

    override def listAll(): Array[String] =
      note("listAll")
      in.listAll()

    override def fileLength(name: String): Long =
      note("fileLength")
      in.fileLength(name)

    override def openInput(name: String, context: IOContext): IndexInput =
      note("openInput")
      in.openInput(name, context)

    private[TestAspenSystems] def crash(): Unit =
      crashed = true
      aspen.stopLeaseRenewal()

    /** What the crashed process's exit releases on the node's disk: the directory's local mirror (its folder's lock,
      * and lucene-aspen's one-mirror-per-folder claim in this JVM), so the node can start again on its data path.
      * Nothing in Aspen is released: the directory stays open, its leases expiring on their own. Closing the mirror
      * also deletes its in-flight partial downloads, which a real crash leaves behind: lucene-aspen's own tests and the
      * real-system restart in `scripts/check-plugin-aspen.sh` cover those
      */
    def exit(): Unit =
      aspen.localMirror.foreach(_.close())

    private def ensureAlive(): Unit =
      if crashed then
        throw new IOException(CrashedMessage)

    override def obtainLock(name: String): Lock =
      note(s"obtainLock($name)")
      val gate = if name == AspenDirectory.WriteLock then Option(gates.remove(key)) else None
      gate.filterNot(_.afterObtain).foreach(_.hold())
      val start = java.lang.System.nanoTime()
      val token = aspen.lockToken
      if name == AspenDirectory.WriteLock then
        obtainedWriteLock = true
      val lock = in.obtainLock(name)
      val waited = (java.lang.System.nanoTime() - start).nanos
      if name == AspenDirectory.WriteLock then
        lockWaits.computeIfAbsent(key, _ => new ConcurrentLinkedQueue()).add(waited)
      val tracked = Option.when(name == AspenDirectory.WriteLock):
        val t = TrackedLock(key._2, aspen.index.name, lockSeq.incrementAndGet(), token, waited, this)
        writeLocks.computeIfAbsent(key._1, _ => new ConcurrentLinkedQueue()).add(t)
        t
      gate.filter(_.afterObtain).foreach(_.hold())
      new Lock:
        override def close(): Unit =
          if !crashed then
            val failing = Option(failedReleases.get(key))
            if name == AspenDirectory.WriteLock && failing.exists(_.getAndDecrement() > 0) then
              // This release only: disarmed in `finally`, even if the close throws before lucene-aspen runs the hook
              aspen.beforeLockRelease = () =>
                throw new IOException(s"simulated failure releasing $name of ${aspen.index.name}")
              try lock.close()
              finally aspen.beforeLockRelease = () => ()
            else
              lock.close()
            tracked.foreach(_.released = true)

        override def ensureValid(): Unit = lock.ensureValid()

    override def createOutput(name: String, context: IOContext): IndexOutput =
      note("createOutput")
      ensureAlive()
      beforeOutput(key._1, aspen.index.name, name)
      in.createOutput(name, context)

    override def createTempOutput(prefix: String, suffix: String, context: IOContext): IndexOutput =
      note("createTempOutput")
      ensureAlive()
      in.createTempOutput(prefix, suffix, context)

    override def sync(names: java.util.Collection[String]): Unit =
      note("sync")
      ensureAlive()
      in.sync(names)

    override def syncMetaData(): Unit =
      note("syncMetaData")
      ensureAlive()
      in.syncMetaData()

    override def rename(source: String, dest: String): Unit =
      note("rename")
      ensureAlive()
      in.rename(source, dest)

    /** A dead process deletes nothing, but quietly: the writer's rollback on close would warn of a failed delete */
    override def deleteFile(name: String): Unit =
      note("deleteFile")
      if !crashed then
        in.deleteFile(name)

    override def close(): Unit =
      note("close")
      if !crashed then
        Option(directories.get(key)).foreach(_.remove(this))
        in.close()
        closed = true
