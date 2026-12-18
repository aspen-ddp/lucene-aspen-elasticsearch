package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexNameInUse, NoSuchIndex}
import org.apache.lucene.store.{Directory, FilterDirectory}
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.index.IndexSettings
import org.elasticsearch.index.shard.ShardPath
import org.elasticsearch.plugins.IndexStorePlugin

import java.io.IOException
import java.util.concurrent.Executors
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.util.Try

/** The `aspen` store type's directory factory: each shard's directory is an `AspenDirectory` on the Aspen index named
  * `elasticsearch/<index UUID>/<shard number>`, opened, or created if there is none, over the node's `AspenClient`, and
  * wrapped in an `AspenShardDirectory` for Elasticsearch's size accounting. Whether the shard is new or restarting is
  * Elasticsearch's recovery's call, not this one's. See "Shard to Aspen index" in
  * docs/superpowers/specs/2026-12-18-store-design.md
  *
  * `newDirectory` runs on the cluster applier thread, which must never wait on Aspen: a node still applying a cluster
  * state after `cluster.follower_lag.timeout` (90 s) is removed from the cluster. So it only makes its checks, starts
  * the open on its own threads and returns at once, over an `AspenPendingDirectory`: the shard's first use (its
  * recovery, on the generic pool) waits for the open, and a failed open fails that use, so Elasticsearch's allocation
  * retries try again. See docs/superpowers/specs/2026-12-18-applier-and-restore-design.md
  *
  * The open waits up to `connectWait` for the node's connection to Aspen, opens or creates the shard's index (never
  * creating it once the shard's directory is closed, so a shard deleted meanwhile leaves no index behind), opens its
  * directory, and sets the directory's lock token to the shard's primary term, so every write the shard makes through
  * it is fenced at that term: Elasticsearch's own writes before the engine starts (an empty store's first commit, a
  * restore's files and new history) as well as the engine's. Every primary placement raises the term in the index
  * metadata, which is current when the shard is created.
  *
  * @param node          the node's Aspen client and options (`AspenPlugin.aspenNode`), waiting at most the given time
  *                      for the connection: `None` on a node without `aspen.client.config`, and an `IOException` while
  *                      the node cannot reach Aspen, which fails the shard
  * @param configured    whether the node has `aspen.client.config`, answered without waiting
  * @param connectWait   how long a shard's open waits for the node's connection to Aspen
  * @param openDirectory opens or creates a shard's Aspen index by name, then its directory with the given options,
  *                      creating the index only while the last argument says the shard still wants it (tests wrap it)
  */
final class AspenDirectoryFactory(node: FiniteDuration => Option[AspenNode],
                                  configured: () => Boolean,
                                  connectWait: FiniteDuration,
                                  openDirectory: AspenDirectoryFactory.Opener = AspenDirectoryFactory.openOrCreate)
    extends IndexStorePlugin.DirectoryFactory:

  /** Elasticsearch creates every shard's directory with its routing; without one there is no shard to open */
  override def newDirectory(indexSettings: IndexSettings, shardPath: ShardPath): Directory =
    throw new UnsupportedOperationException(s"index.store.type ${AspenPlugin.StoreType} opens a shard's directory " +
      s"only with its routing (${shardPath.getShardId})")

  override def newDirectory(indexSettings: IndexSettings, shardPath: ShardPath, shardRouting: ShardRouting): Directory =
    if !shardRouting.primary then
      throw new IllegalStateException(s"${shardRouting.shardId} is a replica of an index.aspen.enabled index, which " +
        "has none until copy-free replicas (stage 3)")
    if !configured() then throw new IllegalStateException(AspenDirectoryFactory.NoNodeMessage)
    val shard = shardPath.getShardId.id
    val name = AspenDirectoryFactory.indexName(indexSettings.getUUID, shard)
    val term = indexSettings.getIndexMetadata.primaryTerm(shard)
    AspenShardDirectory(AspenPendingDirectory(name, wanted =>
      given ExecutionContext = AspenDirectoryFactory.openers
      Future(blocking(node(connectWait)))
        .map(_.getOrElse(throw new IllegalStateException(AspenDirectoryFactory.NoNodeMessage)))
        .flatMap(n => openDirectory(n, name, n.options, wanted))
        .map: directory =>
          try
            setLockToken(directory, term)
            directory
          catch
            case e: Throwable =>
              // Not returned, so nothing else would close it: its lease would be renewed for as long as the node runs
              Try(directory.close())
              throw e))

  private def setLockToken(directory: Directory, term: Long): Unit =
    FilterDirectory.unwrap(directory) match
      case dir: AspenDirectory => dir.setLockToken(term)
      case other => throw new IllegalStateException(s"Expected an AspenDirectory, got ${other.getClass.getName}")

object AspenDirectoryFactory:
  /** Opens or creates a shard's Aspen index by name, then its directory with the given options, creating the index
    * only while the last argument answers true
    */
  type Opener = (AspenNode, String, DirectoryOptions, () => Boolean) => Future[Directory]

  /** Runs shards' opens (the wait for the node's connection, and `AspenDirectory.open`, which blocks until the
    * directory's lease is in place) off both the cluster applier thread and the node's `ExecutionContext` (whose
    * threads the lease's own work may need): daemon threads, made as needed and dropped when idle
    */
  private val openers: ExecutionContext = ExecutionContext.fromExecutorService(
    Executors.newCachedThreadPool: r =>
      val t = new Thread(r, "aspen-directory-open")
      t.setDaemon(true)
      t)

  /** Opens `name`, creating it on `NoSuchIndex` (only while `mayCreate()`; otherwise it fails with an `IOException`)
    * and opening it again if the create loses a race (`IndexNameInUse`), then opens its directory with `options`
    */
  def openOrCreate(n: AspenNode, name: String, options: DirectoryOptions, mayCreate: () => Boolean)
      : Future[Directory] =
    given ExecutionContext = n.executionContext
    AspenIndex.open(n.client, name, options)
      .recoverWith:
        case _: NoSuchIndex if !mayCreate() =>
          Future.failed(new IOException(s"The shard's directory was closed before its Aspen index $name was created"))
        case _: NoSuchIndex =>
          AspenIndex.create(n.client, name, n.config, options).recoverWith:
            case _: IndexNameInUse => AspenIndex.open(n.client, name, options)
      .flatMap(index => Future(blocking(AspenDirectory.open(index, options)))(using openers))

  val NoNodeMessage: String = "index.aspen.enabled shards need the node setting aspen.client.config: this node has " +
    "no Aspen client, so it cannot host them"

  /** The name of a shard's Aspen index, in lucene-aspen's registry namespace. An Elasticsearch index's UUID is never
    * reused by another index, so names never collide across clusters sharing an Aspen system; a restore over a closed
    * index keeps its UUID, and so restores into its Aspen indexes
    */
  def indexName(indexUUID: String, shard: Int): String = s"elasticsearch/$indexUUID/$shard"
