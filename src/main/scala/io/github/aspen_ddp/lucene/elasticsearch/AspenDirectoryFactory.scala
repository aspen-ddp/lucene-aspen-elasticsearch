package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexNameInUse, NoSuchIndex,
  PrewarmOptions}
import org.apache.lucene.store.{Directory, FilterDirectory}
import org.elasticsearch.cluster.routing.ShardRouting
import org.elasticsearch.index.IndexSettings
import org.elasticsearch.index.shard.ShardPath
import org.elasticsearch.plugins.IndexStorePlugin

import java.io.IOException
import java.util.concurrent.{Executors, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise, blocking}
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
  * metadata, which is current when the shard is created. A replica's directory reads its primary's index in place: its
  * open never creates the index (a replica allocated before its primary's index exists fails, and is retried) and sets
  * no lock token, as a replica never writes nor takes `write.lock` (its `AspenShardDirectory` answers `write.lock`
  * without reaching Aspen).
  *
  * A primary's directory lists and looks files up with settled reads (`settledReads`), which miss no commit made before
  * them. Elasticsearch reads the last commit several times before its `IndexWriter` takes `write.lock`, and an ordinary
  * read can miss that commit while some of Aspen's stores have yet to apply it. A search replica's reads stay ordinary:
  * it polls, so the next poll finds what one missed, while a settled read can wait for as long as a store is silent
  *
  * On a hot node, a shard mirrors its index under its shard folder (`AspenMirrors.mirrorOptions` through
  * `AspenNode.mirror`, never waiting on open for a download), a closed index's shard too, so that closing and reopening
  * an index never downloads it again; a shard on a warm node, an index-only primary, or a shard with a custom
  * `index.data_path`, opens remote and moves a leftover mirror out of its folder (`AspenMirrors.deleteLeftover`). Both
  * happen in the open, off the cluster applier thread; a mirrored open is registered (`AspenMirrors.opening`) before
  * `newDirectory` returns, so a leftover move never takes a folder about to be opened. See "Mirrored shards" in
  * docs/superpowers/specs/2026-12-20-hot-and-warm-tiers-design.md
  *
  * An index-only primary (of a separated index) warms nothing either: warming and the mirror both make searches fast,
  * and it serves none. What it reads for merges and gets comes from Aspen through the block cache
  *
  * @param node          the node's Aspen client and options (`AspenPlugin.aspenNode`), waiting at most the given time
  *                      for the connection: `None` on a node without `aspen.client.config`, and an `IOException` while
  *                      the node cannot reach Aspen, which fails the shard
  * @param configured    whether the node has `aspen.client.config`, answered without waiting
  * @param connectWait   how long a shard's open waits for the node's connection to Aspen
  * @param openDirectory opens or creates a shard's Aspen index by name, then its directory with the given options,
  *                      creating the index only while the last argument says the shard still wants it (tests wrap it)
  * @param openTimeout   the outer bound on `openDirectory`, from the node's directory options: a safety net well above
  *                      the sum of its steps' own bounds, so that an open that never completes fails the shard's
  *                      recovery instead of holding a generic thread for good (a directory it opens late is closed)
  */
final class AspenDirectoryFactory(node: FiniteDuration => Option[AspenNode],
                                  configured: () => Boolean,
                                  connectWait: FiniteDuration,
                                  openDirectory: AspenDirectoryFactory.Opener = AspenDirectoryFactory.openOrCreate,
                                  openTimeout: DirectoryOptions => FiniteDuration = AspenDirectoryFactory.openTimeout,
                                  hot: () => Boolean = () => false)
    extends IndexStorePlugin.DirectoryFactory:

  /** The wait for the node's connection in progress, shared by every shard opened meanwhile: a node given many shards
    * while Aspen is unreachable holds one opener thread for it, not one per shard
    */
  private var connecting: Future[Option[AspenNode]] = Future.successful(None)

  private def connection(): Future[Option[AspenNode]] = synchronized:
    if connecting.isCompleted then
      connecting = Future(blocking(node(connectWait)))(using AspenDirectoryFactory.openers)
    connecting

  /** Every copy of a shard opens the same Aspen index, so a primary's relocation hands it over instead of copying it:
    * the fork sends it to `StatelessPrimaryRelocationAction`, which the plugin handles
    * (`TransportAspenPrimaryRelocationAction`)
    */
  override def sharesStoreAcrossCopies(): Boolean = true

  /** Elasticsearch creates every shard's directory with its routing; without one there is no shard to open */
  override def newDirectory(indexSettings: IndexSettings, shardPath: ShardPath): Directory =
    throw new UnsupportedOperationException(s"index.store.type ${AspenPlugin.StoreType} opens a shard's directory " +
      s"only with its routing (${shardPath.getShardId})")

  override def newDirectory(indexSettings: IndexSettings, shardPath: ShardPath, shardRouting: ShardRouting): Directory =
    if !configured() then throw new IllegalStateException(AspenDirectoryFactory.NoNodeMessage)
    val shard = shardPath.getShardId.id
    val name = AspenDirectoryFactory.indexName(indexSettings.getUUID, shard)
    // A replica reads its primary's index in place: it never creates it, nor fences anyone
    val term = if shardRouting.primary then Some(indexSettings.getIndexMetadata.primaryTerm(shard)) else None
    // Every shard on a hot node mirrors, a closed index's too: its commit does not change, so a complete mirror
    // downloads nothing and stays counted on the node's disk, and reopening the index reuses it. A custom
    // `index.data_path` shard is remote: its mirror folder, under `path.shared_data`, is outside the entitlements
    // An index-only primary's too: the mirror is for searches
    val mirrored = hot() && !shardPath.isCustomDataPath && shardRouting.isSearchable
    // Registered before the open starts, so a leftover move never takes the folder from under it
    val opened = Promise[Directory]()
    if mirrored then
      AspenMirrors.opening(AspenMirrors.folder(shardPath), opened.future)(using ExecutionContext.parasitic)
    val pending =
      try AspenPendingDirectory(name, wanted =>
        given ExecutionContext = AspenDirectoryFactory.openers
        val mayCreate = if shardRouting.primary then wanted else () => false
        connection()
          .map(_.getOrElse(throw new IllegalStateException(AspenDirectoryFactory.NoNodeMessage)))
          .flatMap: n =>
            val mirror = n.mirror.filter(_ => mirrored).map(_(shardPath).copy(waitOnOpen = false))
            if mirror.isEmpty then
              AspenMirrors.deleteLeftover(shardPath, wanted)
            else
              AspenMirrors.sweepTrash(Seq(shardPath.getRootDataPath))
            val prewarm = if shardRouting.isSearchable then n.options.prewarm else AspenDirectoryFactory.NoPrewarm
            val options = n.options.copy(mirror = mirror, prewarm = prewarm,
              settledReads = shardRouting.primary)
            AspenDirectoryFactory.bounded(name, openDirectory(n, name, options, mayCreate),
              openTimeout(n.options))
          .map: directory =>
            try
              val aspen = aspenOf(directory)
              term.foreach(aspen.setLockToken)
              directory
            catch
              case e: Throwable =>
                // Not returned, so nothing else would close it: its lease would be renewed as long as the node runs
                Try(directory.close())
                throw e)
      catch
        case e: Throwable =>
          opened.tryFailure(e)
          throw e
    opened.completeWith(pending.opening)
    AspenShardDirectory(pending, replica = !shardRouting.primary)

  private def aspenOf(directory: Directory): AspenDirectory =
    FilterDirectory.unwrap(directory) match
      case dir: AspenDirectory => dir
      case other => throw new IllegalStateException(s"Expected an AspenDirectory, got ${other.getClass.getName}")

object AspenDirectoryFactory:
  /** Disables warming, for a copy no search reaches */
  private val NoPrewarm = PrewarmOptions(maxBytes = 0)

  /** The default outer bound on a shard's open: its steps (open, create, open again, the directory's open and its
    * lease) are each bounded by `ioTimeout`, so four of them and a lease's expiry is a bound none should reach
    */
  def openTimeout(options: DirectoryOptions): FiniteDuration = options.ioTimeout * 4 + options.leaseExpiry

  /** Times out opens, on one daemon thread */
  private val timer = Executors.newSingleThreadScheduledExecutor: r =>
    val t = new Thread(r, "aspen-directory-open-timer")
    t.setDaemon(true)
    t

  /** `open`, failed with an `IOException` if it has not completed within `timeout`; a directory it opens later is
    * closed, releasing its lease
    */
  private def bounded(name: String, open: Future[Directory], timeout: FiniteDuration): Future[Directory] =
    val result = Promise[Directory]()
    val timing = timer.schedule((() =>
      if result.tryFailure(new IOException(s"Opening the Aspen directory of $name did not finish within $timeout"))
      then open.foreach(d => Try(d.close()))(using ExecutionContext.parasitic)): Runnable,
      timeout.toMillis, TimeUnit.MILLISECONDS)
    open.onComplete(t =>
      timing.cancel(false)
      result.tryComplete(t))(using ExecutionContext.parasitic)
    result.future

  /** Opens or creates a shard's Aspen index by name, then its directory with the given options, creating the index
    * only while the last argument answers true
    */
  type Opener = (AspenNode, String, DirectoryOptions, () => Boolean) => Future[Directory]

  /** Runs shards' opens (the wait for the node's connection, and `AspenDirectory.open`, which blocks until the
    * directory's lease is in place) off both the cluster applier thread and the node's `ExecutionContext` (whose
    * threads the lease's own work may need): daemon threads, made as needed and dropped when idle
    */
  private[elasticsearch] val openers: ExecutionContext = ExecutionContext.fromExecutorService(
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
          Future.failed(new IOException(s"The Aspen index $name does not exist, and this shard may not create it: " +
            "its directory was closed before it was created, or the shard is a replica"))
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
