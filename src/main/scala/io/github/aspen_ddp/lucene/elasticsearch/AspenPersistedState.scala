package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.support.SubscribableListener
import org.elasticsearch.cluster.{ClusterName, ClusterState}
import org.elasticsearch.cluster.coordination.CoordinationState.PersistedState
import org.elasticsearch.cluster.metadata.Metadata
import org.elasticsearch.cluster.node.DiscoveryNode
import org.elasticsearch.core.TimeValue
import org.elasticsearch.threadpool.ThreadPool

import java.io.IOException
import java.util.function.UnaryOperator
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.util.Failure

/** A node's term and last accepted cluster state, of which only the elected master's states are stored, in the
  * cluster's state index in Aspen. Every other node, and a master before it has loaded the state, keeps them in memory
  * only, and starts from `initial`. See "Cluster state in Aspen" in docs/Design.md
  *
  * The coordinator calls all of it with its mutex held. What makes the node the writer of a term is that
  * `getLatestStoredState` succeeded for it (`AspenStateTenure`), until the term changes
  *
  * @param record          see `AspenTermCalls`
  * @param metadataUpgrade Elasticsearch's upgrade of metadata loaded from storage, from
  *                        `ClusterCoordinationPlugin.getPersistedStateFactory`
  * @param initial         from `AspenClusterStateService.initialState`
  * @param executor        the plugin's own threads, as loads and writes block them
  */
final class AspenPersistedState(record: () => Future[AspenTermRecord], service: AspenClusterStateService,
                                metadataUpgrade: UnaryOperator[Metadata], initial: ClusterState, threadPool: ThreadPool,
                                loadLimit: FiniteDuration = AspenPersistedState.LoadLimit,
                                writeLimit: FiniteDuration = AspenStateTenure.WriteLimit)
                               (using executor: ExecutionContext) extends PersistedState:
  @volatile private var currentTerm = 0L
  @volatile private var accepted = initial

  // Guarded by this
  private var tenure: Option[AspenStateTenure] = None
  private var loadedTerm = 0L
  private var closed = false

  override def getCurrentTerm: Long = currentTerm

  override def getLastAcceptedState: ClusterState = accepted

  /** In memory only: the term record grants each term once, so a node that forgets the terms it has seen does no harm.
    * A master of an earlier term writes no more
    */
  override def setCurrentTerm(term: Long): Unit =
    end:
      currentTerm = term

  /** As the master, returns once the state is durable; see `AspenStateTenure.write`. If that fails, the last accepted
    * state stays what it was, and the coordinator stands down
    */
  override def setLastAcceptedState(state: ClusterState): Unit =
    if state.nodes.isLocalNodeElectedMaster then
      val writer = synchronized(tenure.filter(_.term == state.term))
      writer.getOrElse(throw new ClusterStateNotWritten(s"version ${state.version} of the cluster state was not " +
        s"written: this node has not loaded the state in Aspen as the master of term ${state.term}")).write(state)
    accepted = state

  /** Loads the state for the new master of `term`, answering null if the node is to go on from its last accepted state:
    * it is as new as the one in Aspen, or a new cluster's. Any failure, and a timeout, fails the election: it never
    * passes for the absence of a state. Runs on `executor` and answers on the generic pool, in the caller's thread
    * context
    */
  override def getLatestStoredState(term: Long, listener: ActionListener[ClusterState]): Unit =
    val result = new SubscribableListener[ClusterState]
    result.addListener(listener, threadPool.generic(), threadPool.getThreadContext)
    val local = accepted
    val refused = synchronized:
      // The second hold on a term would take the lock from the first
      if closed || term != currentTerm || term <= loadedTerm then
        true
      else
        loadedTerm = term
        false
    if refused then
      result.onFailure(new IOException(s"cannot load the cluster state for term $term: it was loaded already, or the " +
        s"node is at another term ($currentTerm) or stopping"))
    else
      result.addTimeout(TimeValue.timeValueMillis(loadLimit.toMillis), threadPool, threadPool.generic())
      Future.unit.flatMap(_ => record()).map(r => blocking(load(r, term, local, result))).onComplete:
        case Failure(e) => result.onFailure(AspenStateTenure.asException("loading the cluster state failed", e))
        case _ => ()

  private def load(record: AspenTermRecord, term: Long, local: ClusterState,
                   result: SubscribableListener[ClusterState]): Unit =
    // Given up while it waited for the connection to Aspen
    if !result.isDone then
      val opened = AspenStateTenure.open(record, term, service, writeLimit)
      try
        val state = opened.load(local, metadataUpgrade)
        val taken = synchronized:
          val wanted = !closed && term == currentTerm && !result.isDone
          if wanted then
            tenure = Some(opened)
          wanted
        if !taken then
          throw new IOException(s"the cluster state was loaded for term $term too late")
        result.onResponse(state.orNull)
      catch
        case e: Throwable =>
          opened.close()
          throw e

  override def close(): Unit =
    end:
      closed = true

  /** Ends the tenure, if there is one, once `change` is made */
  private def end(change: => Unit): Unit =
    val over = synchronized:
      change
      val t = tenure
      tenure = None
      t
    over.foreach(_.close())

object AspenPersistedState:
  /** The most a load may take. The new master writes heartbeats meanwhile, which keep others from standing. Loading
    * 5,000 indices takes about 2 s
    */
  private[elasticsearch] val LoadLimit: FiniteDuration = 30.seconds

  /** The persisted state of a node that starts. Also writes the node metadata file, whose presence Elasticsearch
    * asserts once this returns
    */
  def start(record: () => Future[AspenTermRecord], service: AspenClusterStateService,
            metadataUpgrade: UnaryOperator[Metadata], clusterName: ClusterName, localNode: DiscoveryNode,
            threadPool: ThreadPool)(using ExecutionContext): AspenPersistedState =
    val initial = service.initialState(clusterName, localNode)
    service.writeNodeMetadata(initial)
    AspenPersistedState(record, service, metadataUpgrade, initial, threadPool)
