package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.lucene.index.{CheckIndex, CorruptIndexException, DirectoryReader, IndexFormatTooNewException,
  IndexFormatTooOldException, IndexNotFoundException, SegmentInfos}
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

import java.io.{ByteArrayOutputStream, FileNotFoundException, IOException, PrintStream, UncheckedIOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{NoSuchFileException, Path}
import java.util.function.LongSupplier
import scala.jdk.CollectionConverters.*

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

  /** Reads the state of `commit`, the newest in `directory`, after checking the index */
  def read(directory: AspenDirectory, lock: Lock, commit: SegmentInfos): OnDiskState =
    directory.preload(commit.files(true).asScala)
    check(directory, lock, directory.index.name)
    val reader = DirectoryReader.open(directory)
    try
      // A master of a higher term may have committed since
      if reader.getIndexCommit.getGeneration != commit.getGeneration then
        throw new IOException(s"commit ${commit.getGeneration} of ${directory.index.name} was not the one read")
      loadOnDiskState(Path.of(directory.index.name), reader)
    finally reader.close()

  /** Checks the checksums of the index `name` in `directory`: `ClusterStateDamaged` if they are wrong, and what the
    * read failed with if the index cannot be read. If `lock` was taken over meanwhile it fails `WriterFenced` instead,
    * as the next master deletes files of the commit being checked. `CheckIndex` would take `write.lock` itself, and
    * release it when closed: it is given `lock`, held by the caller, and is not closed
    */
  private[elasticsearch] def check(directory: Directory, lock: Lock, name: String): Unit =
    val report = new ByteArrayOutputStream
    val check = new CheckIndex(directory, lock)
    check.setThreadCount(1)
    check.setInfoStream(new PrintStream(report, true, UTF_8))
    check.setLevel(CheckIndex.Level.MIN_LEVEL_FOR_CHECKSUM_CHECKS)
    // A failure is thrown as it is, not reported as a problem of the index
    check.setFailFast(true)
    val clean =
      try check.checkIndex().clean
      catch case e: Exception if isCorruption(e) => false
    if !clean then
      lock.ensureValid()
      report.toString(UTF_8).linesIterator.foreach(line => log.error(s"checkIndex: $line"))
      throw new ClusterStateDamaged(s"The cluster state index $name is corrupt")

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

  /** The newest commit in `directory`, or `None` if it has none. Both are proven only while it holds `write.lock`: its
    * reads are settled then, where ordinary ones can miss the last commit of the previous master
    */
  def newestCommit(directory: AspenDirectory): Option[SegmentInfos] =
    try Some(SegmentInfos.readLatestCommit(directory))
    catch case _: IndexNotFoundException => None

  /** Whether `e`, thrown by a check of an index, says that the index is damaged (a file missing included), not that it
    * could not be read. Lucene adds to a failed read what it then found of the file's checksum, as a suppressed
    * `CorruptIndexException`, so only causes count
    */
  private def isCorruption(e: Throwable): Boolean =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).exists:
      case _: (CorruptIndexException | IndexFormatTooOldException | IndexFormatTooNewException |
        CheckIndex.CheckIndexException | NoSuchFileException | FileNotFoundException) => true
      case _ => false
