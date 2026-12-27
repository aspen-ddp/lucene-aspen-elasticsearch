package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.ClusterState
import org.elasticsearch.cluster.coordination.PreVoteCollector
import org.elasticsearch.cluster.coordination.stateless.{AtomicRegisterPreVoteCollector, StoreHeartbeatService}
import org.elasticsearch.cluster.node.DiscoveryNode
import org.elasticsearch.core.{Releasable, TimeValue}
import org.elasticsearch.threadpool.ThreadPool

/** Decides, from the last master's heartbeat, whether a candidate stands for election: Elasticsearch's
  * `AtomicRegisterPreVoteCollector`, but a node that has accepted no cluster state since it started waits one heartbeat
  * interval longer after the last heartbeat. If it won, every shard would be allocated afresh, so nodes that still have
  * the state get to stand first. Where there never was a heartbeat, in a new cluster, it does not wait. See "What the
  * mode costs" in docs/Design.md
  *
  * @param withState    for a node with a state
  * @param withoutState for one without
  */
private[elasticsearch] final class AspenPreVoteCollector(withState: AtomicRegisterPreVoteCollector,
                                                         withoutState: AtomicRegisterPreVoteCollector)
    extends PreVoteCollector:

  /** A node starts at version 0, and every published state has a higher one */
  override def start(clusterState: ClusterState, broadcastNodes: java.lang.Iterable[DiscoveryNode]): Releasable =
    val collector = if clusterState.version == 0 then withoutState else withState
    collector.start(clusterState, broadcastNodes)

private[elasticsearch] object AspenPreVoteCollector:
  /** @param frequency how often the master writes a heartbeat to `store`
    * @param missed    after how many intervals without one a node with a state may stand
    */
  def factory(store: AspenHeartbeatStore, threadPool: ThreadPool, frequency: TimeValue,
              missed: Int): PreVoteCollector.Factory =
    (_, startElection, _, _, _, _) =>
      // Only reads heartbeats: the coordinator starts and stops its own service
      def after(intervals: Long): AtomicRegisterPreVoteCollector =
        val expiry = TimeValue.timeValueMillis(frequency.millis * intervals)
        new AtomicRegisterPreVoteCollector(
          new StoreHeartbeatService(store, threadPool, frequency, expiry, store.currentTerm), startElection)
      new AspenPreVoteCollector(after(missed), after(missed + 1L))
