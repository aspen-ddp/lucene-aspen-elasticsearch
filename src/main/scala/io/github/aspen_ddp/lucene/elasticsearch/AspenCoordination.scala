package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.ClusterName
import org.elasticsearch.cluster.coordination.PreVoteCollector
import org.elasticsearch.cluster.coordination.stateless.{AtomicRegisterPreVoteCollector, StoreHeartbeatService}
import org.elasticsearch.cluster.metadata.Metadata
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.TimeValue
import org.elasticsearch.env.NodeEnvironment
import org.elasticsearch.plugins.ClusterCoordinationPlugin.{PersistedClusterStateServiceFactory, PersistedStateFactory}
import org.elasticsearch.threadpool.ThreadPool

import java.util.function.UnaryOperator
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}

/** The parts that keep a cluster's state in Aspen, connected for one node: what `AspenPlugin` gives Elasticsearch's
  * coordinator when `aspen.cluster_state.enabled` is set. All of them share one term record, opened, or created, when
  * the first election asks for it, so nothing here waits for Aspen while the node starts. See "Cluster state in Aspen"
  * in docs/Design.md
  *
  * @param node     the node's connection to Aspen (`AspenNodeConnection.connected`), asked again after a failure
  * @param executor the plugin's own threads, which loads and writes of the state block
  */
private[elasticsearch] final class AspenCoordination(settings: Settings, node: () => Future[AspenNode],
                                                     nodeEnvironment: NodeEnvironment, threadPool: ThreadPool)
                                                    (using executor: ExecutionContext):
  private val clusterName = ClusterName.CLUSTER_NAME_SETTING.get(settings)

  // Guarded by this
  private var opening: Option[Future[AspenTermRecord]] = None

  /** The cluster's term record. Calls share an attempt that is under way, and its success for good; after a failure the
    * next call tries again
    */
  private[elasticsearch] def record(): Future[AspenTermRecord] = synchronized:
    opening.filter(_.value.forall(_.isSuccess)).getOrElse:
      val attempt = Future.unit.flatMap(_ => node()).flatMap(AspenTermRecord.openOrCreate(_, clusterName.value))
      opening = Some(attempt)
      attempt

  val electionStrategy: AspenElectionStrategy = AspenElectionStrategy(() => record(), threadPool)

  /** Writes this node's heartbeats while it is the master, and tells it, as a candidate, whether there is one */
  val heartbeatService: StoreHeartbeatService =
    val frequency = AspenNodeSettings.HeartbeatFrequency.get(settings)
    val expiry = TimeValue.timeValueMillis(frequency.millis * AspenNodeSettings.MaxMissedHeartbeats.get(settings))
    val store = AspenHeartbeatStore(() => record(), frequency.millis.millis, threadPool)
    new StoreHeartbeatService(store, threadPool, frequency, expiry, store.currentTerm)

  /** Pre-voting that asks the heartbeats, not the other nodes */
  def preVoteCollectorFactory: PreVoteCollector.Factory =
    (_, startElection, _, _, _, _) => new AtomicRegisterPreVoteCollector(heartbeatService, startElection)

  /** The node's term and accepted state. The data paths are marked first: from here on the node takes part in a cluster
    * in the mode
    */
  def persistedStateFactory(metadataUpgrade: UnaryOperator[Metadata]): PersistedStateFactory =
    (_, transportService, service) =>
      service match
        case service: AspenClusterStateService =>
          AspenClusterStateGuards.mark(nodeEnvironment.nodeDataPaths(), clusterName.value)
          AspenPersistedState.start(() => record(), service, metadataUpgrade, clusterName,
            transportService.getLocalNode, transportService.getThreadPool)
        case other => throw new IllegalStateException(s"another plugin supplies the cluster state's format: $other")

private[elasticsearch] object AspenCoordination:
  /** The format of the cluster state. Elasticsearch asks for it before it creates the plugins' components */
  val stateServiceFactory: PersistedClusterStateServiceFactory =
    (nodeEnvironment, registry, clusterSettings, threadPool, compatibilityVersions) =>
      AspenClusterStateService(nodeEnvironment.nodeDataPaths(), nodeEnvironment.nodeId(), registry, clusterSettings,
        () => threadPool.relativeTimeInMillis(), compatibilityVersions)
