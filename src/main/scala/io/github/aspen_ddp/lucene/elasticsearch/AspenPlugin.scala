package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.cmdline.ClientSession
import org.elasticsearch.common.settings.{ClusterSettings, Setting, Settings}
import org.elasticsearch.env.{Environment, NodeEnvironment}
import org.elasticsearch.cluster.metadata.{AutoExpandReplicas, IndexMetadata, Metadata}
import org.elasticsearch.index.{IndexModule, IndexSettingProvider, IndexSettings}
import org.elasticsearch.index.engine.EngineFactory
import org.elasticsearch.index.translog.TranslogProvider
import org.elasticsearch.logging.LogManager
import io.github.aspen_ddp.lucene.DirectoryOptions
import org.apache.lucene.store.{Directory, FilterDirectory}
import org.elasticsearch.index.shard.{IndexEventListener, IndexShard, ShardId}
import org.elasticsearch.cluster.NamedDiff
import org.elasticsearch.cluster.routing.allocation.ExistingShardsAllocator
import org.elasticsearch.common.io.stream.NamedWriteableRegistry
import org.elasticsearch.xcontent.{NamedXContentRegistry, ParseField, XContentParser}
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDecider
import org.elasticsearch.snapshots.RestoredIndexMetadataValidator
import org.elasticsearch.plugins.{ActionPlugin, ClusterPlugin, EnginePlugin, IndexStorePlugin, Plugin}
import org.elasticsearch.plugins.ActionPlugin.ActionHandler
import org.elasticsearch.action.termvectors.EnsureDocsSearchableAction
import org.elasticsearch.cluster.routing.ShardRoutingRoleStrategy
import org.elasticsearch.indices.recovery.StatelessUnpromotableRelocationAction

import java.util.concurrent.{Executors, ThreadFactory}
import java.util.concurrent.atomic.AtomicInteger
import java.util.{Collections, Optional}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** The plugin that stores shards of Aspen indices in Aspen through lucene-aspen. Its parts (the translog, the store,
  * replicas, allocation, caches and tiers) are added stage by stage: see docs/Design.md. For an index whose
  * `index.store.type` is `aspen` it supplies the engine factory and the translog provider; for any other index,
  * nothing, so Elasticsearch's own apply. Its shard role strategy makes an Aspen index's replicas search replicas,
  * which its actions recover copy-free and keep searchable. Each node has one connection to Aspen
  * (`AspenNodeConnection`), started in the background of node startup when `aspen.client.config` is set
  */
class AspenPlugin extends Plugin with EnginePlugin with IndexStorePlugin with ClusterPlugin with ActionPlugin:
  LinkageCheck.run()

  private lazy val engineFactory = AspenEngineFactory()
  private lazy val translogProvider = AspenTranslogProvider()

  /** The node's connection to Aspen, set once by `startAspen`; `None` on a node without `aspen.client.config` */
  @volatile private var aspenConnection: Option[AspenNodeConnection] = None

  /** Runs connection attempts, and is the `ExecutionContext` of the node's directories */
  private lazy val aspenPool = Executors.newCachedThreadPool(AspenPlugin.daemonThreads("aspen-node"))

  /** `aspenPool` as an `ExecutionContext` that logs uncaught failures, not to stderr */
  private lazy val aspenContext: ExecutionContext =
    ExecutionContext.fromExecutorService(aspenPool, AspenPlugin.reportFailure)

  override def getSettings: java.util.List[Setting[?]] = (AspenStoreSettings.Enabled +: AspenNodeSettings.all).asJava

  /** Makes `index.aspen.enabled` select the `aspen` store type and allocator, see `AspenStoreSettings` */
  override def getAdditionalIndexSettingProviders(parameters: IndexSettingProvider.Parameters)
      : java.util.Collection[IndexSettingProvider] =
    Collections.singletonList(AspenStoreSettings.provider)

  /** Checks an index's settings (`AspenStoreSettings.check`), and refuses shrink, split and clone involving an Aspen
    * index: `MetadataCreateIndexService` builds a temporary `IndexService` from a new index's final settings, through
    * `IndicesService`, which calls this, before it publishes the index. A resize target carries
    * `index.resize.source.uuid` and the source's settings, so an Aspen source shows there as `index.aspen.enabled` or,
    * if that is overridden, as the `aspen` store type
    */
  override def onIndexModule(indexModule: IndexModule): Unit =
    val settings = indexModule.getSettings
    // A resize target inherits its source's settings: refused as a resize first, so the message says what was refused
    val aspen = AspenStoreSettings.Enabled.get(settings) ||
      IndexModule.INDEX_STORE_TYPE_SETTING.get(settings) == AspenPlugin.StoreType
    if aspen && IndexMetadata.INDEX_RESIZE_SOURCE_UUID.exists(settings) then
      throw new IllegalArgumentException(AspenPlugin.ResizeMessage)
    AspenStoreSettings.check(settings)
    if AspenStoreSettings.Enabled.get(settings) then
      // A shard closed while its directory's open is pending (its recovery holding the store open): the open must not
      // create the shard's Aspen index, and the recovery should end now (`AspenPendingDirectory.abandon`). A closing
      // shard's hand-off mark is forgotten (`AspenHandoffs`)
      indexModule.addIndexEventListener(new IndexEventListener:
        override def beforeIndexShardClosed(shardId: ShardId, shard: IndexShard, settings: Settings): Unit =
          Option(shard).foreach: s =>
            AspenHandoffs.clear(s.store())
            FilterDirectory.unwrap(s.store().directory()) match
              case pending: AspenPendingDirectory => pending.abandon()
              case _ => ())
      // Settings updates: an open index's are applied to its settings through this validator before they are
      // published, so auto-expanded replicas are refused (a closed index's are checked by `check`, on a new temporary
      // index)
      indexModule.addSettingsUpdateConsumer(IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING,
        (_: AutoExpandReplicas) => (), (a: AutoExpandReplicas) => AspenStoreSettings.checkAutoExpand(a))

  override def createComponents(services: Plugin.PluginServices): java.util.Collection[?] =
    startAspen(services.environment(), services.nodeEnvironment())
    // On every node; it acts only while the node is the elected master
    val cleaner = AspenIndexCleaner(services.clusterService(), services.threadPool(), () => aspenNode())
    services.clusterService().addListener(cleaner)
    Collections.emptyList[Object]()

  /** `AspenDeletions`, the project custom of pending deletions of Aspen indexes, and its diff */
  override def getNamedWriteables: java.util.List[NamedWriteableRegistry.Entry] =
    java.util.List.of(
      new NamedWriteableRegistry.Entry(classOf[Metadata.ProjectCustom], AspenDeletions.TYPE, AspenDeletions.read(_)),
      new NamedWriteableRegistry.Entry(classOf[NamedDiff[?]], AspenDeletions.TYPE, AspenDeletions.readDiff(_)))

  /** `AspenDeletions` in the gateway metadata and the cluster state API */
  override def getNamedXContent: java.util.List[NamedXContentRegistry.Entry] =
    java.util.List.of(new NamedXContentRegistry.Entry(classOf[Metadata.ProjectCustom],
      new ParseField(AspenDeletions.TYPE), (p: XContentParser) => AspenDeletions.fromXContent(p)))

  /** Validates the node settings (bad values, and a client config file outside the config directory, fail startup),
    * and, when `aspen.client.config` is set, starts connecting to Aspen in the background: an unreachable Aspen system
    * fails only Aspen shards, until it is reachable
    */
  private[elasticsearch] def startAspen(environment: Environment, nodeEnvironment: NodeEnvironment): Unit =
    val settings = environment.settings
    if AspenNodeSettings.ClientConfig.get(settings).nonEmpty then
      AspenNodeSettings.clientConfigPath(settings, environment.configDir)
      AspenNodeSettings.indexConfig(settings)
      val nodeId = nodeEnvironment.nodeId
      given ExecutionContext = aspenContext
      val connection = AspenNodeConnection(
        () => newAspenNode(settings, environment, nodeId).getOrElse(throw new IllegalStateException(
          s"${AspenNodeSettings.ClientConfig.getKey} is not set")),
        aspenRetryFloor, aspenConnectWait)
      aspenConnection = Some(connection)
      connection.start()

  /** The least time between a failed connection attempt and the next; tests shorten it */
  protected def aspenRetryFloor: FiniteDuration = 5.seconds

  /** How long `aspenNode()` waits for a connection attempt in progress, off the cluster applier thread; tests shorten
    * it
    */
  protected def aspenConnectWait: FiniteDuration = 30.seconds

  /** The node's Aspen client and shard index configuration, or `None` when `aspen.client.config` is empty. Opens the
    * client as Aspen's command-line client does, from the client config file (under the node's config directory);
    * blocks, and fails if Aspen cannot be reached. Runs on the plugin's pool, in the background of node startup and
    * again on demand after a failure. Tests override it to use an in-memory Aspen system's client
    */
  protected def newAspenNode(settings: Settings, environment: Environment, nodeId: String): Option[AspenNode] =
    val configFile = AspenNodeSettings.ClientConfig.get(settings)
    if configFile.isEmpty then
      None
    else
      val config = AspenNodeSettings.indexConfig(settings)
      val path = os.Path(AspenNodeSettings.clientConfigPath(settings, environment.configDir))
      val (client, network, _) = ClientSession.createAspenClient(ClientSession.open(path, None))
      val release = () =>
        Try(client.shutdown())
        Try(network.shutdown(1.second))
        ()
      // Released if anything from here fails, or each retry would leak a client and its QUIC network
      try
        // As Aspen's command-line client does: gives the network the client its pool and host lookups use. Without it,
        // nothing reaches a pool other than the bootstrap pool
        network.startIoThread(client)
        Some(new AspenNode(client, config, AspenNode.directoryOptions(nodeId), release)(using aspenContext))
      catch
        case e: Throwable =>
          release()
          throw e

  /** The node's `AspenNode`, for what needs the node's Aspen client off the cluster applier thread: `None` on a node
    * without `aspen.client.config`; otherwise waits up to `aspenConnectWait` for the connection, and fails
    * `IOException` if Aspen cannot be reached (see `AspenNodeConnection.node`)
    */
  def aspenNode(): Option[AspenNode] = aspenConnection.map(_.node())

  /** As `aspenNode()`, waiting up to `within` for the connection */
  private[elasticsearch] def aspenNode(within: FiniteDuration): Option[AspenNode] =
    aspenConnection.map(_.node(within))

  /** Opens or creates a shard's Aspen index and opens its directory (`AspenDirectoryFactory.openOrCreate`, creating the
    * index only while `mayCreate()`); tests wrap the directory
    */
  protected def aspenOpenDirectory(node: AspenNode, name: String, options: DirectoryOptions, mayCreate: () => Boolean)
      : Future[Directory] =
    AspenDirectoryFactory.openOrCreate(node, name, options, mayCreate)

  /** The `aspen` store type: an `AspenDirectory` per shard over the node's client, opened off the cluster applier
    * thread, waiting up to `aspenConnectWait` for the node's connection
    */
  override def getDirectoryFactories: java.util.Map[String, IndexStorePlugin.DirectoryFactory] =
    Collections.singletonMap[String, IndexStorePlugin.DirectoryFactory](AspenPlugin.StoreType,
      AspenDirectoryFactory(aspenNode(_), () => aspenConnection.isDefined, aspenConnectWait,
        aspenOpenDirectory))

  /** Refuses, before anything changes, a restore that would give an Aspen index another store type
    * (`AspenStoreSettings.checkRestore`)
    */
  override def getRestoredIndexMetadataValidators: java.util.Collection[RestoredIndexMetadataValidator] =
    Collections.singletonList[RestoredIndexMetadataValidator]((_, snapshot, restored) =>
      AspenStoreSettings.checkRestore(snapshot, restored))

  /** Refuses moving started shards of Aspen indices until copy-free relocation (`AspenMoveDecider`) */
  override def createAllocationDeciders(settings: Settings, clusterSettings: ClusterSettings)
      : java.util.Collection[AllocationDecider] =
    Collections.singletonList(AspenMoveDecider())

  /** `SEARCH_ONLY` replicas for Aspen indices, `DEFAULT` copies for every other index (`AspenRoleStrategy`).
    * Elasticsearch refuses to start with two plugins' strategies
    */
  override def getShardRoutingRoleStrategy: ShardRoutingRoleStrategy = AspenRoleStrategy

  /** The recovery of a search replica, an open (`TransportAspenReplicaRecoveryAction`), and making documents
    * searchable on replicas for realtime term vectors (`TransportAspenEnsureDocsSearchableAction`): Elasticsearch
    * sends both actions but registers handlers for them only in stateless mode
    */
  override def getActions: java.util.List[ActionHandler] =
    java.util.List.of(
      new ActionHandler(StatelessUnpromotableRelocationAction.TYPE, classOf[TransportAspenReplicaRecoveryAction]),
      new ActionHandler(EnsureDocsSearchableAction.TYPE, classOf[TransportAspenEnsureDocsSearchableAction]))

  /** The `aspen` existing-shards allocator, which Aspen indices name (`AspenShardsAllocator`) */
  override def getExistingShardsAllocators: java.util.Map[String, ExistingShardsAllocator] =
    Collections.singletonMap(AspenStoreSettings.AllocatorName, AspenShardsAllocator())

  /** Releases the node's Aspen client if it connected, best-effort: crash-only, nothing depends on it */
  override def close(): Unit =
    aspenConnection.foreach(c => Try(c.close()))

  override def getEngineFactory(indexSettings: IndexSettings): Optional[EngineFactory] =
    if isAspen(indexSettings) then Optional.of(engineFactory) else Optional.empty()

  override def getTranslogProvider(indexSettings: IndexSettings): Optional[TranslogProvider] =
    if isAspen(indexSettings) then Optional.of(translogProvider) else Optional.empty()

  private def isAspen(indexSettings: IndexSettings): Boolean =
    IndexModule.INDEX_STORE_TYPE_SETTING.get(indexSettings.getSettings) == AspenPlugin.StoreType

object AspenPlugin:
  /** The `index.store.type` of indices whose shards are in Aspen */
  val StoreType = "aspen"

  val ResizeMessage: String = "index.aspen.enabled indices cannot be shrunk, split or cloned, nor be the target of one"

  private val log = LogManager.getLogger(classOf[AspenPlugin])

  private def reportFailure(e: Throwable): Unit =
    log.warn("an Aspen task failed", e)

  /** Daemon threads named `<prefix>-<n>`, so they never keep the JVM alive */
  private def daemonThreads(prefix: String): ThreadFactory =
    val count = AtomicInteger()
    (r: Runnable) =>
      val t = new Thread(r, s"$prefix-${count.incrementAndGet()}")
      t.setDaemon(true)
      t
