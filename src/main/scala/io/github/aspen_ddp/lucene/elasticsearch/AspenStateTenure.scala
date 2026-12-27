package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, NoSuchIndex, SmallFileOptions}
import org.apache.lucene.store.{FilterDirectory, Lock}
import org.elasticsearch.{ElasticsearchException, ExceptionsHelper}
import org.elasticsearch.cluster.ClusterState
import org.elasticsearch.cluster.coordination.CoordinationMetadata
import org.elasticsearch.cluster.coordination.CoordinationMetadata.VotingConfiguration
import org.elasticsearch.cluster.metadata.Metadata
import org.elasticsearch.gateway.PersistedClusterStateService.{OnDiskStateMetadata, Writer}
import org.elasticsearch.logging.LogManager

import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.function.UnaryOperator
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Promise}
import scala.util.control.NonFatal
import scala.util.Failure

/** A cluster state that was not written, or whose write has an unknown outcome */
final class ClusterStateNotWritten(message: String, cause: Exception = null)
  extends ElasticsearchException(message, cause)

/** One master's hold on the cluster's state index, for one term: the index's `write.lock`, taken at the term as its
  * lock token, the state read under it, and the writer. After any failure it writes nothing more; the next master, on
  * this node or another, takes the lock from it at a higher term, whatever this one is still doing.
  *
  * `load` blocks for as long as Aspen takes, `write` for at most `writeLimit`. `write` and `close` are not called at
  * once
  *
  * @param executor runs the writes, and what is left of one that was given up, which may block it for minutes
  */
private[elasticsearch] final class AspenStateTenure private (
    val term: Long, directory: AspenDirectory, lock: Lock, service: AspenClusterStateService,
    writeLimit: FiniteDuration)(using executor: ExecutionContext):
  import AspenStateTenure.*

  private val ended = new AtomicBoolean(false)

  // Used by the executor's tasks, of which one runs at a time
  private var writer: Option[Writer] = None
  private var written: Option[ClusterState] = None

  /** The state in Aspen, prepared for use, if it is newer than `local`, the one this node last accepted: of a higher
    * term, or of the same term and a higher version. Otherwise `None`: the node goes on from `local`, which can be a
    * state that the last master sent out and then failed to write. So a node that is up to date keeps the routing
    * table, which is not stored.
    *
    * `local`, if such an unwritten state, can be of a lower term and yet a higher version than the one in Aspen. The
    * state returned then has the version of `local`: `CoordinationState` publishes only versions above that, and would
    * refuse every publication of this node. No two states get to look the same, as this one is only what the first
    * state of this term, which is above both, is made from.
    *
    * `upgrade` is Elasticsearch's upgrade of loaded metadata
    */
  def load(local: ClusterState, upgrade: UnaryOperator[Metadata]): Option[ClusterState] =
    val stored = AspenClusterStateService.newestCommit(directory).map(commit => commit -> service.describe(commit))
    checkIdentity(local, stored.map(_._2))
    stored.filter((_, state) => isNewer(state, local)).map: (commit, _) =>
      val state = service.read(directory, lock, commit)
      val upgraded = upgrade(state.metadata)
      val localNode = local.nodes.getLocalNode
      // The voters stored are the last master's. `CoordinationState` asserts that the first state published has the
      // committed configuration this node had, and the new master is the only voter from then on
      val coordination = CoordinationMetadata.builder(upgraded.coordinationMetadata)
        .lastCommittedConfiguration(local.getLastCommittedConfiguration)
        .lastAcceptedConfiguration(VotingConfiguration.of(localNode))
        .build()
      val version = state.lastAcceptedVersion.max(local.version)
      service.prepare(local.getClusterName, version, upgraded.withCoordinationMetadata(coordination), localNode)

  private def checkIdentity(local: ClusterState, stored: Option[OnDiskStateMetadata]): Unit =
    val name = directory.index.name
    val joined = Option.when(local.metadata.clusterUUIDCommitted)(local.metadata.clusterUUID)
    (joined, stored) match
      case (Some(uuid), None) =>
        throw new ClusterStateDamaged(s"The state index $name holds no state, but this node is in its cluster, $uuid")
      case (Some(uuid), Some(state)) if state.clusterUUID != uuid =>
        throw new ClusterStateDamaged(s"The state index $name holds cluster ${state.clusterUUID}, but this node is " +
          s"in cluster $uuid")
      case (_, Some(state)) if state.currentTerm >= term =>
        throw new ClusterStateDamaged(s"The state index $name holds a state of term ${state.currentTerm}, but the " +
          s"cluster's term record has only granted term $term: the record was replaced, or, if the terms are equal, " +
          "this node was elected again at a term it had before it restarted, which the next election puts right")
      case _ => ()

  /** Writes `state`, of this term, and returns once it is durable: the whole state the first time, then what changed.
    * Fails `ClusterStateNotWritten` after `writeLimit` at most, however many Aspen calls are still to be made, each
    * with a timeout of its own. A write given up then goes on, and may still commit. That is safe, as this term writes
    * nothing more, and the next master takes the lock, which ends this one's writes, before it reads
    */
  def write(state: ClusterState): Unit =
    if ended.get then
      throw new ClusterStateNotWritten(s"$about: an earlier write of the term failed, or the term is over")
    val result = Promise[Unit]()
    try
      executor.execute(() => runWrite(state, result))
      Await.ready(result.future, writeLimit)
    catch
      // Whichever completes it first decides: a write that has just succeeded is not given up
      case e: InterruptedException =>
        Thread.currentThread.interrupt()
        result.tryFailure(e)
      case NonFatal(e) => result.tryFailure(asException("the write was given up", e))
    result.future.value match
      case Some(Failure(e: Exception)) =>
        ended.set(true)
        throw new ClusterStateNotWritten(s"$about: version ${state.version} was not written, or its outcome is " +
          s"unknown ($e)", e)
      case _ => ()

  private def about = s"the cluster state in ${directory.index.name} at term $term"

  private def runWrite(state: ClusterState, result: Promise[Unit]): Unit =
    try
      // Given up before it started
      if !result.isCompleted then
        val w = writer.getOrElse(service.createWriter(new Held(directory, lock)))
        writer = Some(w)
        written match
          case Some(previous) => w.writeIncrementalStateAndCommit(term, previous, state)
          case None => w.writeFullStateAndCommit(term, state)
        written = Some(state)
      if !result.trySuccess(()) then
        log.warn(s"$about: the write of version ${state.version} ended after it was given up")
        release()
    catch
      case e: Throwable =>
        // The caller first: closing waits for Aspen again
        result.tryFailure(asException("the write failed", e))
        release()
        // What is wrong with the JVM itself still ends the process
        if e.isInstanceOf[VirtualMachineError] then
          throw e

  /** Ends the tenure, in the background. The lock is released, best effort: a higher term takes it anyway */
  def close(): Unit =
    if ended.compareAndSet(false, true) then
      try executor.execute(() => release())
      catch case NonFatal(e) => log.debug(s"$about: not closed, as the node is stopping", e)

  /** Closes the writer whatever state a failure left it in: left open, it can hold changes of the failed write, which
    * its next commit would store
    */
  private def release(): Unit =
    writer.foreach(w => quietly(w.close()))
    quietly(lock.close())
    quietly(directory.close())

  private def quietly(close: => Unit): Unit =
    try close
    catch case NonFatal(e) => log.debug(s"$about: closing failed", e)

private[elasticsearch] object AspenStateTenure:
  private val log = LogManager.getLogger(classOf[AspenStateTenure])

  /** Below the 30 s after which Elasticsearch gives a publication up */
  val WriteLimit: FiniteDuration = 20.seconds

  /** The most a single Aspen call may take. With one host of three down a commit took 12 s in all. It does not bound a
    * write or a load, which make many calls, but how long one given up keeps its thread. Nor does it bound a
    * transaction that the stores leave undecided, whose outcome Aspen reports as unknown after 22 s
    * (`TransactionHorizon.clientGiveUp(TransactionHorizon.Horizon)`). As this and `WriteLimit` are below that, one such
    * transaction fails the write and ends the term: look at both again if Aspen's horizon changes
    */
  private val IoTimeout: FiniteDuration = 15.seconds

  /** Takes the state index's lock at `term`, blocking. From then on no master of an earlier term can commit. Fails at
    * once if the lock was taken at a higher term, or is held at this one
    */
  def open(record: AspenTermRecord, term: Long, service: AspenClusterStateService, writeLimit: FiniteDuration)
          (using ExecutionContext): AspenStateTenure =
    val node = record.node
    val opts = options(node.options)
    val index =
      try Await.result(AspenIndex.open(node.client, record.stateIndexName, opts), opts.ioTimeout * 2)
      catch case _: NoSuchIndex => throw record.stateIndexMissing
    val directory = AspenDirectory.open(index, opts)(using node.executionContext)
    try
      directory.setLockToken(term)
      AspenStateTenure(term, directory, directory.obtainLock(AspenDirectory.WriteLock), service, writeLimit)
    catch
      case e: Throwable =>
        directory.close()
        throw e

  /** Those of the node's shards, but for small files, which make a commit fast, no local mirror, and no wait for a lock
    * held at the same term: each term has one master, which takes it once
    */
  private[elasticsearch] def options(node: DirectoryOptions): DirectoryOptions =
    node.copy(smallFiles = Some(SmallFileOptions()), mirror = None, lockWait = Duration.Zero,
      ioTimeout = node.ioTimeout.min(IoTimeout))

  /** Gives the writer's `IndexWriter`, which takes `write.lock` itself, the lock held since before the state was read:
    * nothing may come between the two. Closing it closes the directory
    */
  private final class Held(directory: AspenDirectory, lock: Lock) extends FilterDirectory(directory):
    private val handed = new AtomicBoolean(false)
    override def obtainLock(name: String): Lock =
      if name == AspenDirectory.WriteLock && handed.compareAndSet(false, true) then lock else super.obtainLock(name)

  /** `e` as an exception without an `Error` anywhere in it: Elasticsearch ends the process on one, even as a cause.
    * Assertions, and Lucene, throw them for what is here only a failed write or election
    */
  def asException(what: String, e: Throwable): Exception =
    val error = ExceptionsHelper.maybeError(e)
    e match
      case e: Exception if error.isEmpty => e
      case _ =>
        log.error(s"$what: ${ExceptionsHelper.stackTrace(e)}")
        new IOException(s"$what: $e")

  private def isNewer(stored: OnDiskStateMetadata, local: ClusterState): Boolean =
    // The term it was written at is the state's own: a tenure writes only states of its term
    stored.currentTerm > local.term ||
      (stored.currentTerm == local.term && stored.lastAcceptedVersion > local.version)
