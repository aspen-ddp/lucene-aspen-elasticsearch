package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.logging.log4j.LogManager
import org.elasticsearch.action.ActionListener
import org.elasticsearch.cluster.ClusterState
import org.elasticsearch.cluster.coordination.CoordinationMetadata.VotingConfiguration
import org.elasticsearch.cluster.coordination.CoordinationState.VoteCollection
import org.elasticsearch.cluster.coordination.{CoordinationStateRejectedException, ElectionStrategy, StartJoinRequest}
import org.elasticsearch.cluster.node.DiscoveryNode
import org.elasticsearch.threadpool.ThreadPool

import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}

/** Elections decided by the cluster's term record instead of by votes: a node stands only at a term the record granted
  * to it, and the record grants each term once, so a term has one candidate whatever nodes have forgotten. The
  * candidate's own vote then elects it. See "Cluster state in Aspen" in docs/Design.md. Threads: `AspenTermCalls`
  *
  * @param record see `AspenTermCalls`
  */
final class AspenElectionStrategy(record: () => Future[AspenTermRecord], threadPool: ThreadPool)(using ExecutionContext)
  extends ElectionStrategy:
  import AspenElectionStrategy.*

  private val calls = AspenTermCalls(record, threadPool)

  /** The ids of the nodes left out of elections so far, each of which is logged once */
  private val leftOut = ConcurrentHashMap.newKeySet[String]()

  /** Claims a term for the candidate and starts the election at the term granted, which is `proposedTerm` or higher. No
    * grant, no election: a failed claim only fails the listener, and Elasticsearch tries again
    */
  override def onNewElection(candidate: DiscoveryNode, proposedTerm: Long,
                             listener: ActionListener[StartJoinRequest]): Unit =
    calls(ClaimLimit, listener): (r, limit) =>
      r.claim(proposedTerm, candidate.getId, limit).map(granted => new StartJoinRequest(candidate, granted))

  /** Not a node of the other kind of cluster, which could not join. Asked, it would take the election's term, and stand
    * down if it is the master of its own cluster. The candidate needs no vote but its own
    */
  override def shouldSendStartJoinRequest(candidate: DiscoveryNode, discovered: DiscoveryNode): Boolean =
    val ask = AspenClusterStateGuards.sameKind(candidate, discovered)
    if !ask && leftOut.add(discovered.getId) then
      val setting = AspenNodeSettings.ClusterStateEnabled.getKey
      log.warn(s"found node ${discovered.descriptionWithoutAttributes}, which does not have $setting set to true as " +
        "this node has, so they cannot be in one cluster, and it is left out of elections. If it belongs in this " +
        s"cluster, set $setting to true on it; if not, give this node another cluster.name, or discovery.seed_hosts " +
        "that do not name it")
    ask

  /** Fails unless the record can be read and still holds `term`. This only stops a deposed master early: a claim may
    * follow the read at once. What keeps its writes out is the state index's `write.lock`
    */
  override def beforeCommit(term: Long, version: Long, listener: ActionListener[Void]): Unit =
    calls(CommitCheckLimit, listener): (r, limit) =>
      r.read(limit).map[Void]: state =>
        if state.term != term then
          throw new CoordinationStateRejectedException(s"cluster state version $version of term $term is not " +
            s"committed: the current term is ${state.term}, claimed by node ${state.owner}")
        null

  /** The configurations don't matter: a recovered state names the voters of a cluster that may be gone */
  override def isElectionQuorum(localNode: DiscoveryNode, localCurrentTerm: Long, localAcceptedTerm: Long,
                                localAcceptedVersion: Long, lastCommittedConfiguration: VotingConfiguration,
                                lastAcceptedConfiguration: VotingConfiguration, joinVotes: VoteCollection): Boolean =
    joinVotes.containsVoteFor(localNode)

  /** The master's own acceptance, which is what made the state durable in Aspen. Each new master makes itself the only
    * voter of the states it publishes (`SingleNodeReconfigurator`). With any other configuration, votes would not prove
    * that the master accepted the state, so there is no quorum
    */
  override def isPublishQuorum(votes: VoteCollection, lastCommittedConfiguration: VotingConfiguration,
                               latestPublishedConfiguration: VotingConfiguration): Boolean =
    latestPublishedConfiguration.getNodeIds.size == 1 && votes.isQuorum(latestPublishedConfiguration)

  /** Never: a new master replaces the voter of the state it recovered, committed or not */
  override def isInvalidReconfiguration(clusterState: ClusterState, lastAcceptedConfiguration: VotingConfiguration,
                                        lastCommittedConfiguration: VotingConfiguration): Boolean = false

  /** Always, voting exclusions or not: any one master-eligible node must be able to run the cluster */
  override def nodeMayWinElection(lastAcceptedState: ClusterState,
                                  node: DiscoveryNode): ElectionStrategy.NodeEligibility =
    ElectionStrategy.NODE_MAY_WIN_ELECTION

  override protected def satisfiesAdditionalQuorumConstraints(
      localNode: DiscoveryNode, localCurrentTerm: Long, localAcceptedTerm: Long, localAcceptedVersion: Long,
      lastCommittedConfiguration: VotingConfiguration, lastAcceptedConfiguration: VotingConfiguration,
      joinVotes: VoteCollection): Boolean = true

object AspenElectionStrategy:
  private val log = LogManager.getLogger(classOf[AspenElectionStrategy])

  /** The name it is registered under */
  val Name = "aspen"

  /** Long enough to settle a claim whose outcome Aspen reports as unknown, which takes 22 s: Aspen's
    * `TransactionHorizon.clientGiveUp(TransactionHorizon.Horizon)`, 20 s and a start lead of 2 s. It must stay above
    * that: were Aspen's horizon longer, every such claim would be a failed election. A claim still retrying long after
    * its election was given up could only depose the master elected meanwhile
    */
  private[elasticsearch] val ClaimLimit: FiniteDuration = 30.seconds

  /** Bounds how long a publication outlives its timeout. Elasticsearch counts it as committed once the check has begun,
    * so the timeout does not end it: it stays the current one, and the master publishes nothing else, until the check
    * ends. After a state write of 20 s, the longest there is, that is still within the default timeout of 30 s
    */
  private[elasticsearch] val CommitCheckLimit: FiniteDuration = 8.seconds
