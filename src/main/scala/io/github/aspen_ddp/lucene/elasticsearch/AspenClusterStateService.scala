package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex}
import io.github.aspen_ddp.lucene.impl.Keys
import org.apache.lucene.index.{CheckIndex, DirectoryReader, IndexFileNames, SegmentInfos}
import org.apache.lucene.store.{Directory, Lock}
import org.elasticsearch.cluster.coordination.CoordinationMetadata
import org.elasticsearch.cluster.coordination.CoordinationMetadata.VotingConfiguration
import org.elasticsearch.cluster.metadata.Metadata
import org.elasticsearch.cluster.node.DiscoveryNode
import org.elasticsearch.cluster.version.CompatibilityVersions
import org.elasticsearch.cluster.{ClusterName, ClusterState}
import org.elasticsearch.common.settings.ClusterSettings
import org.elasticsearch.gateway.PersistedClusterStateService.{OnDiskState, OnDiskStateMetadata, Writer}
import org.elasticsearch.gateway.{ClusterStateUpdaters, PersistedClusterStateService}
import org.elasticsearch.logging.LogManager
import org.elasticsearch.xcontent.NamedXContentRegistry

import java.io.{ByteArrayOutputStream, IOException, PrintStream, UncheckedIOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Path
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.function.LongSupplier
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Elasticsearch's cluster state format, in the Lucene index of an `AspenDirectory`: writing, checking and reading it,
  * and preparing what was read for use. It decides neither who writes nor when (`AspenPersistedState`). The node's data
  * paths get only the node metadata file. See "Cluster state in Aspen" in docs/Design.md
  *
  * @param compatibilityVersions this node's
  */
final class AspenClusterStateService(dataPaths: Array[Path], nodeId: String, registry: NamedXContentRegistry,
                                     clusterSettings: ClusterSettings, relativeTimeMillis: LongSupplier,
                                     compatibilityVersions: CompatibilityVersions)
    extends PersistedClusterStateService(dataPaths, nodeId, registry, clusterSettings, relativeTimeMillis, () => false):
  import AspenClusterStateService.*

  /** The directory for the writer being made on this thread. Making one waits for Aspen, so an abandoned attempt must
    * not keep another thread from making the next
    */
  private val target = new ThreadLocal[Directory]

  /** Makes the writers. A service opens one directory for each of its paths, whatever `path.data` lists, so this one
    * has a single path, which is only a label
    */
  private object writers extends PersistedClusterStateService(Array(Path.of("aspen")), nodeId, registry,
      clusterSettings, relativeTimeMillis, () => false):
    override protected def createDirectory(path: Path): Directory = target.get
    /** Not the default's `IOError`, which ends the process: a master that was deposed or cut off only stands down */
    override protected def onCommitFailure(e: IOException): RuntimeException =
      new UncheckedIOException("the commit failed, or its outcome is unknown", e)

  /** A writer to `directory`, whose first write must be a full one. It closes the directory when it is closed, and when
    * this fails
    */
  def createWriter(directory: Directory): Writer =
    target.set(directory)
    try writers.createWriter()
    finally target.remove()

  /** Never: the state is in Aspen only */
  override def createWriter(): Writer =
    throw new UnsupportedOperationException("the cluster state is not written to this node's data paths")

  /** Describes the state of `commit`. Fails if a newer version wrote it, or one too old to upgrade from directly */
  def describe(commit: SegmentInfos): OnDiskStateMetadata =
    val userData = commit.getUserData
    try PersistedClusterStateService.nodeMetadata(userData).verifyUpgradeToCurrentVersion()
    catch case e: IllegalStateException =>
      throw new IOException(s"this node's version cannot use the cluster state in Aspen: ${e.getMessage}", e)
    loadOnDiskStateMetadataFromUserData(userData)

  /** Reads the state of `commit`, the newest in `directory`, after checking the index's checksums. `CheckIndex` would
    * take `write.lock` itself, and release it when closed: it is given `lock`, held by the caller, and is not closed
    */
  def read(directory: AspenDirectory, lock: Lock, commit: SegmentInfos): OnDiskState =
    directory.preload(commit.files(true).asScala)
    val report = new ByteArrayOutputStream
    val check = new CheckIndex(directory, lock)
    check.setThreadCount(1)
    check.setInfoStream(new PrintStream(report, true, UTF_8))
    check.setLevel(CheckIndex.Level.MIN_LEVEL_FOR_CHECKSUM_CHECKS)
    if !check.checkIndex().clean then
      report.toString(UTF_8).linesIterator.foreach(line => log.error(s"checkIndex: $line"))
      throw new ClusterStateDamaged(s"The cluster state index ${directory.index.name} is corrupt")
    val reader = DirectoryReader.open(directory)
    try
      if reader.getIndexCommit.getGeneration != commit.getGeneration then
        throw new IOException(s"commit ${commit.getGeneration} of ${directory.index.name} was not the one read")
      loadOnDiskState(Path.of(directory.index.name), reader)
    finally reader.close()

  /** The state with `metadata`, loaded and upgraded, prepared as `GatewayMetaState` prepares one at startup */
  def prepare(clusterName: ClusterName, version: Long, metadata: Metadata, localNode: DiscoveryNode): ClusterState =
    val loaded = ClusterState.builder(clusterName).version(version).metadata(metadata).build()
    val blocked = ClusterStateUpdaters.addStateNotRecoveredBlock(loaded)
    val local = ClusterStateUpdaters.setLocalNode(blocked, localNode, compatibilityVersions)
    val archived = ClusterStateUpdaters.upgradeAndArchiveUnknownOrInvalidSettings(local, clusterSettings)
    ClusterStateUpdaters.recoverClusterBlocks(archived)

  /** The state a node starts with: term 0 and nothing in it, but what a node needs to be elected and start a new
    * cluster. `CoordinationState` rejects every join while the voting configuration is empty, so a master-eligible
    * node's names itself; and it has a cluster UUID, which stays uncommitted, and is replaced by the cluster's when the
    * node joins or loads one
    */
  def initialState(clusterName: ClusterName, localNode: DiscoveryNode): ClusterState =
    val metadata = Metadata.builder()
    if localNode.isMasterNode then
      val self = VotingConfiguration.of(localNode)
      metadata.generateClusterUuidIfNeeded().coordinationMetadata(
        CoordinationMetadata.builder().lastAcceptedConfiguration(self).lastCommittedConfiguration(self).build())
    prepare(clusterName, 0L, metadata.build(), localNode)

  /** Writes the node metadata file, from which the node keeps its ID when it restarts. Elasticsearch asks for the
    * node's term and votes to be durable first, as a node that forgot them could vote twice under one ID. Here every
    * node forgets them, safely: the term record grants a term to one candidate only, once, and only that candidate's
    * own vote counts
    */
  def writeNodeMetadata(initial: ClusterState): Unit =
    // A node that neither holds data nor can be master has no data path
    if dataPaths.nonEmpty then
      writeLegacyNodeMetadata(initial)

private[elasticsearch] object AspenClusterStateService:
  private val log = LogManager.getLogger(classOf[AspenClusterStateService])

  /** The newest commit in `directory`, which must hold `write.lock`, or `None` if it is proven to have none.
    *
    * The directory's own listing proves neither: Aspen's ordinary reads can miss a transaction that has committed while
    * some stores have yet to apply it, here the last commit of the previous master, or see the delete of the commit
    * before it alone. So this lists with settled reads, which miss nothing. `preload`, under the lock, then makes the
    * commit part of the directory's listing, which `CheckIndex`, `DirectoryReader` and `IndexWriter` go by. It stays
    * there while the directory keeps its content in memory, so call this again before making a writer: one that missed
    * the commit would number its own below it, and no later master would read those
    */
  def newestCommit(directory: AspenDirectory, timeout: FiniteDuration): Option[SegmentInfos] =
    val index = directory.index
    val names =
      // The reads give up at the deadline themselves
      try Await.result(listFiles(index, timeout.fromNow), timeout + 1.second)
      catch case NonFatal(e) => throw new IOException(s"listing the cluster state index ${index.name} failed", e)
    val newest = SegmentInfos.getLastCommitGeneration(names.toArray)
    if newest >= 0 then
      // With the segments' descriptions, which are read with the commit: ordinary reads can miss them too
      directory.preload(IndexFileNames.fileNameFromGeneration(IndexFileNames.SEGMENTS, "", newest) ::
        names.filter(_.endsWith(".si")).toList)
    val shown = SegmentInfos.getLastCommitGeneration(directory.listAll())
    if shown != newest then
      throw new IOException(s"the newest commit of ${index.name} is $newest, but its listing shows $shown")
    Option.when(newest >= 0)(SegmentInfos.readLatestCommit(directory))

  /** The names of the files of `index`, listed with settled reads: none that a committed transaction made is missing */
  def listFiles(index: AspenIndex, deadline: Deadline): Future[Iterable[String]] =
    given ExecutionContext = index.client.clientContext
    val settled = new KVObjectRootManager(index.client, Keys.FilesTree, index.root,
      readWith = Some(index.client.settledReaderBy(deadline)))
    val names = new ConcurrentLinkedQueue[String]
    new TieredKeyValueList(index.client, settled).foreach: (_, key, _) =>
      names.add(new String(key.bytes, UTF_8))
      Future.unit
    .map(_ => names.asScala)
