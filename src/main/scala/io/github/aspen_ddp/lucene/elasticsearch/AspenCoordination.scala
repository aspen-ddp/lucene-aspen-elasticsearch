package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.ClusterName
import org.elasticsearch.cluster.coordination.PreVoteCollector
import org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService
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

  private val frequency = AspenNodeSettings.HeartbeatFrequency.get(settings)
  private val missed = AspenNodeSettings.MaxMissedHeartbeats.get(settings).intValue
  private val heartbeats = AspenHeartbeatStore(() => record(), frequency.millis.millis, threadPool)

  /** Writes this node's heartbeats while it is the master */
  val heartbeatService: StoreHeartbeatService =
    new StoreHeartbeatService(heartbeats, threadPool, frequency, TimeValue.timeValueMillis(frequency.millis * missed),
      heartbeats.currentTerm)

  /** Pre-voting that asks the heartbeats, not the other nodes */
  def preVoteCollectorFactory: PreVoteCollector.Factory =
    AspenPreVoteCollector.factory(heartbeats, threadPool, frequency, missed)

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
