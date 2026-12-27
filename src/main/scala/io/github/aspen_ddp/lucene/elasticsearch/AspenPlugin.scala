package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.cmdline.ClientSession
import org.elasticsearch.common.settings.{ClusterSettings, Setting, Settings}
import org.elasticsearch.env.{Environment, NodeEnvironment}
import org.elasticsearch.cluster.metadata.{AutoExpandReplicas, IndexMetadata, Metadata}
import org.elasticsearch.index.{IndexModule, IndexSettingProvider, IndexSettings}
import org.elasticsearch.index.engine.EngineFactory
import org.elasticsearch.index.translog.TranslogProvider
import org.elasticsearch.logging.LogManager
import io.github.aspen_ddp.lucene.{BlockCache, DirectoryOptions, MirrorOptions, PrewarmOptions}
import org.elasticsearch.cluster.node.DiscoveryNode
import org.apache.lucene.store.{Directory, FilterDirectory}
import org.elasticsearch.index.shard.{IndexEventListener, IndexShard, ShardId, ShardPath}
import org.elasticsearch.cluster.routing.allocation.DiskThresholdSettings
import org.elasticsearch.cluster.{ClusterState, NamedDiff}
import org.elasticsearch.cluster.coordination.{ElectionStrategy, LeaderHeartbeatService, PreVoteCollector}
import org.elasticsearch.cluster.coordination.stateless.SingleNodeReconfigurator
import org.elasticsearch.cluster.service.ClusterService
import org.elasticsearch.cluster.routing.allocation.ExistingShardsAllocator
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDecider
import org.elasticsearch.common.io.stream.NamedWriteableRegistry
import org.elasticsearch.xcontent.{NamedXContentRegistry, ParseField, XContentParser}
import org.elasticsearch.snapshots.RestoredIndexMetadataValidator
import org.elasticsearch.plugins.{ActionPlugin, ClusterCoordinationPlugin, ClusterPlugin, EnginePlugin,
  IndexStorePlugin, Plugin}
import org.elasticsearch.plugins.ActionPlugin.ActionHandler
import org.elasticsearch.action.{ActionListener, ActionRequest, ActionResponse, ActionType}
import org.elasticsearch.action.support.MappedActionFilter
import org.elasticsearch.action.termvectors.EnsureDocsSearchableAction
import org.elasticsearch.client.internal.Client
import org.elasticsearch.common.util.concurrent.ThreadContext
import org.elasticsearch.cluster.routing.ShardRoutingRoleStrategy
import org.elasticsearch.indices.recovery.{RecoverySettings, StatelessPrimaryRelocationAction,
  StatelessUnpromotableRelocationAction}

import java.util.concurrent.{Executors, ThreadFactory}
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.{BiConsumer, UnaryOperator}
import java.util.{Collections, Optional}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.{Try, Using}

/** The plugin that stores shards of Aspen indices in Aspen through lucene-aspen. Its parts (the translog, the store,
  * replicas, allocation, caches and tiers) are added stage by stage: see docs/Design.md. For an index whose
  * `index.store.type` is `aspen` it supplies the engine factory and the translog provider; for any other index,
  * nothing, so Elasticsearch's own apply. Its shard role strategy makes an Aspen index's replicas search replicas,
  * which its actions recover copy-free and keep searchable. Each node has one connection to Aspen
  * (`AspenNodeConnection`), started in the background of node startup when `aspen.client.config` is set. With
  * `aspen.cluster_state.enabled`, the cluster state is in Aspen too (`AspenCoordination`).
  *
  * Elasticsearch constructs it with the node's settings, through its one public constructor
  */
class AspenPlugin(nodeSettings: Settings = Settings.EMPTY) extends Plugin with EnginePlugin with IndexStorePlugin
    with ClusterPlugin with ClusterCoordinationPlugin with ActionPlugin:
  LinkageCheck.run()

  /** Primary engines read their shard's assigned search copies from the node's applied cluster state
    * (`createComponents` runs before any engine is made; without it, every shard counts as missing from the state).
    * The rest go between a shard's copies through the node client. A primary announces each point it publishes
    * (`TransportAspenPublishedAction`); a failed announcement is logged at debug and lost (the replicas' fallback poll
    * covers it). It asks its search copies to be held back while nobody searches them (`TransportAspenHoldBackAction`);
    * a failed ask is a refusal, logged at debug. A search replica's engine has its primary flush
    * (`TransportAspenFlushAction`), and, while held, wakes it (`TransportAspenWakeAction`)
    */
  private lazy val engineFactory = AspenEngineFactory(
    searchCopies = shardId =>
      clusterService.flatMap(c => AspenSearchCopies.assigned(c.state(), shardId))
        .map(_.map(_.allocationId.getId).toSet),
    send = (shardId, term, version, done) =>
      executeAsNode(TransportAspenPublishedAction.TYPE, new AspenPublishedRequest(shardId, term, version),
        ActionListener.runAfter(ActionListener.wrap((_: ActionResponse.Empty) => (),
          (e: Exception) => AspenPlugin.log.debug(s"$shardId: announcing a published point failed", e)),
          () => done())),
    flushPrimary = shardId =>
      val generation = Promise[Long]()
      executeAsNode(TransportAspenFlushAction.TYPE, new AspenFlushRequest(shardId),
        ActionListener.wrap((r: AspenFlushResponse) => generation.trySuccess(r.generation): Unit,
          (e: Exception) => generation.tryFailure(e): Unit))
      generation.future,
    ask = (shardId, copy, answer) =>
      // Without a cluster service there is no node client either, and the ask fails
      val node = clusterService.fold("")(_.localNode.getId)
      executeAsNode(TransportAspenHoldBackAction.TYPE, new AspenHoldBackRequest(shardId, copy, node),
        ActionListener.wrap((r: AspenHoldBackResponse) => answer(r.answer),
          (e: Exception) =>
            AspenPlugin.log.debug(s"$shardId: asking search copy $copy to be held back failed", e)
            answer(HoldBackAnswer.Refuse(Duration.Zero)))),
    wakePrimary = (shardId, copy) =>
      val point = Promise[AspenPrimaryEngine.PublishedPoint]()
      executeAsNode(TransportAspenWakeAction.TYPE,
        new AspenWakeRequest(shardId, copy, TransportAspenWakeAction.Timeout),
        ActionListener.wrap((r: AspenWakeResponse) => point.trySuccess(r.point): Unit,
          (e: Exception) => point.tryFailure(e): Unit))
      point.future)

  /** `AspenPlugin.executeAsNode` through the node client `createComponents` set; before it has, `listener` fails */
  private def executeAsNode[Request <: ActionRequest, Response <: ActionResponse]
                           (action: ActionType[Response], request: Request, listener: ActionListener[Response]): Unit =
    nodeClient match
      case None =>
        listener.onFailure(new IllegalStateException(s"no node client yet to send $request"))
      case Some((c, threadContext)) =>
        AspenPlugin.executeAsNode(c, threadContext, action, request, listener)

  /** The node's cluster service, set by `createComponents` */
  @volatile private var clusterService: Option[ClusterService] = None

  /** The node's client and its thread pool's context, set by `createComponents` */
  @volatile private var nodeClient: Option[(Client, ThreadContext)] = None
  private lazy val translogProvider = AspenTranslogProvider()

  /** The node's connection to Aspen, set once by `startAspen`; `None` on a node without `aspen.client.config` */
  @volatile private var aspenConnection: Option[AspenNodeConnection] = None

  /** The node's own block cache (`None` inside: `BlockCache.shared`) and warming limits, set once by `startAspen`
    * before the connection starts, not per connection attempt: a retry would find the disk tier's lock held by the
    * failed attempt's cache
    */
  @volatile private var nodeCache: Option[AspenPlugin.NodeCache] = None

  /** On a hot node with `aspen.client.config`, each shard's mirror (`AspenMirrors.mirrorOptions`), set once by
    * `startAspen` before the connection starts; `None` on a warm node
    */
  @volatile private var nodeMirror: Option[ShardPath => MirrorOptions] = None

  /** With `aspen.cluster_state.enabled`, what the coordinator gets from this plugin, set once by `createComponents` */
  @volatile private var coordination: Option[AspenCoordination] = None

  private val clusterStateInAspen: Boolean = AspenNodeSettings.ClusterStateEnabled.get(nodeSettings)

  /** Runs connection attempts, and is the `ExecutionContext` of the node's directories */
  private lazy val aspenPool = Executors.newCachedThreadPool(AspenPlugin.daemonThreads("aspen-node"))

  /** `aspenPool` as an `ExecutionContext` that logs uncaught failures, not to stderr */
  private lazy val aspenContext: ExecutionContext =
    ExecutionContext.fromExecutorService(aspenPool, AspenPlugin.reportFailure)

  override def getSettings: java.util.List[Setting[?]] =
    (Seq(AspenStoreSettings.Enabled, AspenStoreSettings.PrimarySearchable,
      AspenStoreSettings.ReplicaFallbackPollInterval) ++ AspenNodeSettings.all).asJava

  /** Publishes `aspen.node.copies` to the master, for `AspenCopiesDecider`, and whether the node keeps the cluster
    * state in Aspen to the nodes it meets (`AspenClusterStateGuards.checkJoin`)
    */
  override def additionalSettings: Settings =
    Settings.builder().put(AspenNodeSettings.copiesAttribute(nodeSettings))
      .put(AspenClusterStateGuards.attribute(nodeSettings)).build()

  override def createAllocationDeciders(settings: Settings, clusterSettings: ClusterSettings)
      : java.util.Collection[AllocationDecider] =
    Collections.singletonList(AspenCopiesDecider())

  /** Makes `index.aspen.enabled` select the `aspen` store type and allocator, see `AspenStoreSettings`; with the
    * cluster state in Aspen, makes every index an Aspen index (`AspenEveryIndex`)
    */
  override def getAdditionalIndexSettingProviders(parameters: IndexSettingProvider.Parameters)
      : java.util.Collection[IndexSettingProvider] =
    if clusterStateInAspen then
      java.util.List.of(AspenStoreSettings.everyIndexProvider, AspenEveryIndex.provider)
    else
      Collections.singletonList(AspenStoreSettings.provider)

  /** Checks an index's settings (`AspenStoreSettings.check`), and refuses split and clone involving an Aspen index, and
    * a shrink between stores (`AspenStoreSettings.checkResize`): `MetadataCreateIndexService`
    * builds a temporary `IndexService` from a new index's final settings, through `IndicesService`, which calls this,
    * before it publishes the index
    */
  override def onIndexModule(indexModule: IndexModule): Unit =
    val settings = indexModule.getSettings
    // A resize target inherits its source's settings: refused as a resize first, so the message says what was refused
    AspenStoreSettings.checkResize(settings)
    AspenStoreSettings.check(settings)
    if clusterStateInAspen then
      // Not checked right here, where the settings may be a template's, or those of an index that is in the cluster
      indexModule.addIndexEventListener(AspenEveryIndex.creationCheck)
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
      // An update must not take from it what makes it an Aspen index, on an open or a closed index
      AspenStoreSettings.refuseMarkChanges(indexModule.indexSettings().getScopedSettings)
      // Likewise a separated index's last replica is not taken away
      if AspenStoreSettings.isSeparated(settings) then
        indexModule.addSettingsUpdateConsumer(IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING,
          (_: Integer) => (), (n: Integer) => AspenStoreSettings.checkReplicas(n))

  override def createComponents(services: Plugin.PluginServices): java.util.Collection[?] =
    AspenClusterStateGuards.checkSettings(services.environment().settings)
    AspenClusterStateGuards.checkDataPaths(services.environment().settings,
      services.nodeEnvironment().nodeDataPaths())
    clusterService = Some(services.clusterService())
    nodeClient = Some((services.client(), services.threadPool().getThreadContext))
    startAspen(services.environment(), services.nodeEnvironment(), services.clusterService().getClusterSettings)
    if clusterStateInAspen then
      services.clusterService().addListener(AspenPlainIndexWarning())
      // The guards made sure of a connection
      coordination = aspenConnection.map(c => AspenCoordination(services.environment().settings, () => c.connected(),
        services.nodeEnvironment(), services.threadPool())(using aspenContext))
    // On every node; it acts only while the node is the elected master
    val cleaner = AspenIndexCleaner(services.clusterService(), services.threadPool(), () => aspenNode())
    services.clusterService().addListener(cleaner)
    // A hot node with serve-first off: new hot copies wait for their local copy, in the recovery actions
    val settings = services.environment().settings
    val clusterSettings = services.clusterService().getClusterSettings
    val waits = nodeMirror.isDefined && !AspenNodeSettings.MirrorServeFirst.get(settings)
    val serveFirstWait = AspenServeFirstWait(waits,
      () => AspenNodeSettings.effectiveWait(AspenNodeSettings.MirrorWaitTimeout.get(settings),
        clusterSettings.get(RecoverySettings.INDICES_RECOVERY_ACTIVITY_TIMEOUT_SETTING)),
      services.threadPool())
    Collections.singletonList[Object](serveFirstWait)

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
    * and, when `aspen.client.config` is set, builds the node's block cache (`AspenNodeCache`: a memory size over the
    * JVM's direct memory limit, or a disk tier that cannot be opened, fails startup), on a hot node its shards' mirror
    * policy (whose free-space floor follows the cluster's high disk watermark, through a `DiskThresholdSettings` over
    * `clusterSettings` that tracks its dynamic updates), empties the mirror trash a crash left under each node data
    * path in the background, and starts connecting to Aspen in the background: an unreachable Aspen system fails only
    * Aspen shards, until it is reachable. On a node without `aspen.client.config` the cache, warming and tier settings
    * have no effect, and a warning names those set
    */
  private[elasticsearch] def startAspen(environment: Environment, nodeEnvironment: NodeEnvironment,
                                        clusterSettings: ClusterSettings): Unit =
    val settings = environment.settings
    if AspenNodeSettings.ClientConfig.get(settings).nonEmpty then
      AspenNodeSettings.clientConfigPath(settings, environment.configDir)
      AspenNodeSettings.indexConfig(settings)
      val nodeId = nodeEnvironment.nodeId
      nodeCache = Some(AspenPlugin.NodeCache(AspenNodeCache.build(settings, nodeEnvironment.nodeDataPaths()(0),
        DiscoveryNode.canContainData(settings), AspenNodeCache.directMemoryMax()),
        AspenNodeSettings.prewarmOptions(settings)))
      if AspenNodeSettings.isHot(settings) then
        val thresholds = new DiskThresholdSettings(settings, clusterSettings)
        nodeMirror = Some(AspenMirrors.mirrorOptions(AspenNodeSettings.MirrorServeFirst.get(settings), thresholds))
        val source =
          if AspenNodeSettings.NodeTier.exists(settings) then AspenNodeSettings.NodeTier.getKey
          else "the node's roles"
        AspenPlugin.log.info(s"This node's Aspen tier is hot (from $source): its Aspen shards of open indices keep a " +
          "local mirror under their shard folders")
      // Leftover mirrors a crash left in the trash, deleted in the background
      AspenMirrors.sweepTrash(nodeEnvironment.nodeDataPaths().toSeq)
      given ExecutionContext = aspenContext
      val connection = AspenNodeConnection(
        () => newAspenNode(settings, environment, nodeId).getOrElse(throw new IllegalStateException(
          s"${AspenNodeSettings.ClientConfig.getKey} is not set")),
        aspenRetryFloor, aspenConnectWait)
      aspenConnection = Some(connection)
      connection.start()
    else
      val ignored = AspenNodeSettings.clientOnlySettingsSet(settings)
      if ignored.nonEmpty then
        AspenPlugin.log.warn(s"${ignored.mkString(", ")} ignored: the node has no Aspen client " +
          s"(${AspenNodeSettings.ClientConfig.getKey} is not set)")

  /** The options of the node's shard directories: leases naming `nodeId`, the node's block cache (or
    * `BlockCache.shared`) and its warming limits. Fails `IllegalStateException` before `startAspen` has built them
    */
  protected def nodeDirectoryOptions(nodeId: String): DirectoryOptions =
    val node = nodeCache.getOrElse(throw new IllegalStateException(
      "the node's block cache is built by startAspen, on a node with aspen.client.config"))
    AspenNode.directoryOptions(nodeId, node.cache.getOrElse(BlockCache.shared), node.prewarm)

  /** On a hot node, each shard's mirror (`AspenNode.mirror`); `None` on a warm node, and before `startAspen` */
  protected final def nodeMirrorOptions: Option[ShardPath => MirrorOptions] = nodeMirror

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
        // The mirror and the factory's `hot` both come from `nodeMirror`, and must agree
        Some(new AspenNode(client, config, nodeDirectoryOptions(nodeId), release, nodeMirrorOptions)(
          using aspenContext))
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
    * thread, waiting up to `aspenConnectWait` for the node's connection; mirrored on a hot node
    */
  override def getDirectoryFactories: java.util.Map[String, IndexStorePlugin.DirectoryFactory] =
    // `hot` and `AspenNode.mirror` both come from `nodeMirror`, and must agree: a shard registered as mirrored but
    // opened without a mirror would keep its folder from leftover moves while open
    Collections.singletonMap[String, IndexStorePlugin.DirectoryFactory](AspenPlugin.StoreType,
      AspenDirectoryFactory(aspenNode(_), () => aspenConnection.isDefined, aspenConnectWait,
        aspenOpenDirectory, hot = () => nodeMirror.isDefined))

  /** Refuses, before anything changes, a restore that would give an Aspen index another store type
    * (`AspenStoreSettings.checkRestore`), and, with the cluster state in Aspen, one of an index that is not in Aspen
    * (`AspenEveryIndex.checkRestore`)
    */
  override def getRestoredIndexMetadataValidators: java.util.Collection[RestoredIndexMetadataValidator] =
    Collections.singletonList[RestoredIndexMetadataValidator]((_, snapshot, restored) =>
      if clusterStateInAspen then
        AspenEveryIndex.checkRestore(snapshot, restored)
      AspenStoreSettings.checkRestore(snapshot, restored))

  /** With the cluster state in Aspen, refuses the import of dangling indices */
  override def getMappedActionFilters: java.util.Collection[MappedActionFilter] =
    if clusterStateInAspen then
      Collections.singletonList(AspenEveryIndex.DanglingImportFilter)
    else
      Collections.emptyList()

  /** `SEARCH_ONLY` replicas for Aspen indices, `DEFAULT` copies for every other index (`AspenRoleStrategy`).
    * Elasticsearch refuses to start with two plugins' strategies
    */
  override def getShardRoutingRoleStrategy: ShardRoutingRoleStrategy = AspenRoleStrategy

  /** The recovery of a search replica, an open (`TransportAspenReplicaRecoveryAction`), the relocation of a primary, a
    * hand-off (`TransportAspenPrimaryRelocationAction`), and making documents searchable on replicas for realtime term
    * vectors (`TransportAspenEnsureDocsSearchableAction`): Elasticsearch sends these actions but registers handlers for
    * them only in stateless mode. And the plugin's own: a primary's announcement of each point it publishes to its
    * search replicas (`TransportAspenPublishedAction`), its ask to each to be held back while nobody searches
    * (`TransportAspenHoldBackAction`), and a search replica's requests that its primary flush
    * (`TransportAspenFlushAction`) or wake (`TransportAspenWakeAction`)
    */
  override def getActions: java.util.List[ActionHandler] =
    java.util.List.of(
      new ActionHandler(StatelessUnpromotableRelocationAction.TYPE, classOf[TransportAspenReplicaRecoveryAction]),
      new ActionHandler(StatelessPrimaryRelocationAction.TYPE, classOf[TransportAspenPrimaryRelocationAction]),
      new ActionHandler(EnsureDocsSearchableAction.TYPE, classOf[TransportAspenEnsureDocsSearchableAction]),
      new ActionHandler(TransportAspenPublishedAction.TYPE, classOf[TransportAspenPublishedAction]),
      new ActionHandler(TransportAspenFlushAction.TYPE, classOf[TransportAspenFlushAction]),
      new ActionHandler(TransportAspenHoldBackAction.TYPE, classOf[TransportAspenHoldBackAction]),
      new ActionHandler(TransportAspenWakeAction.TYPE, classOf[TransportAspenWakeAction]))

  /** The `aspen` existing-shards allocator, which Aspen indices name (`AspenShardsAllocator`) */
  override def getExistingShardsAllocators: java.util.Map[String, ExistingShardsAllocator] =
    Collections.singletonMap(AspenStoreSettings.AllocatorName, AspenShardsAllocator())

  // ---- ClusterCoordinationPlugin: nothing without aspen.cluster_state.enabled, but for the validator of joins ----

  /** On a node without the mode too: one that a candidate in the mode found before there was a master is in the first
    * state the new master publishes, though no join of it was validated, and must refuse that state itself
    */
  override def getJoinValidator: BiConsumer[DiscoveryNode, ClusterState] = AspenClusterStateGuards.checkJoin

  override def getElectionStrategies: java.util.Map[String, ElectionStrategy] =
    coordination.map(c => AspenElectionStrategy.Name -> c.electionStrategy).toMap.asJava

  /** Wins over `cluster.election.strategy`, which the voting-only plugin sets */
  override def getElectionStrategyName: Optional[String] = coordination.map(_ => AspenElectionStrategy.Name).toJava

  override def getPersistedClusterStateServiceFactory
      : Optional[ClusterCoordinationPlugin.PersistedClusterStateServiceFactory] =
    Option.when(clusterStateInAspen)(AspenCoordination.stateServiceFactory).toJava

  override def getPersistedStateFactory(metadataUpgrade: UnaryOperator[Metadata])
      : Optional[ClusterCoordinationPlugin.PersistedStateFactory] =
    coordination.map(_.persistedStateFactory(metadataUpgrade)).toJava

  /** The voting configuration is always the master alone */
  override def getReconfiguratorFactory: Optional[ClusterCoordinationPlugin.ReconfiguratorFactory] =
    coordination.map[ClusterCoordinationPlugin.ReconfiguratorFactory](_ => new SingleNodeReconfigurator(_, _)).toJava

  override def getPreVoteCollectorFactory: Optional[PreVoteCollector.Factory] =
    coordination.map(_.preVoteCollectorFactory).toJava

  override def getLeaderHeartbeatService(settings: Settings): Optional[LeaderHeartbeatService] =
    coordination.map[LeaderHeartbeatService](_.heartbeatService).toJava

  /** Releases the node's Aspen client if it connected, then closes the node's own block cache (never
    * `BlockCache.shared`), best-effort: crash-only, nothing depends on either (a dead process's disk tier lock is
    * dropped by the OS, and the tier's next open rescans its folder)
    */
  override def close(): Unit =
    aspenConnection.foreach(c => Try(c.close()))
    nodeCache.flatMap(_.cache).foreach(c => Try(c.close()))

  override def getEngineFactory(indexSettings: IndexSettings): Optional[EngineFactory] =
    if isAspen(indexSettings) then Optional.of(engineFactory) else Optional.empty()

  override def getTranslogProvider(indexSettings: IndexSettings): Optional[TranslogProvider] =
    if isAspen(indexSettings) then Optional.of(translogProvider) else Optional.empty()

  private def isAspen(indexSettings: IndexSettings): Boolean =
    IndexModule.INDEX_STORE_TYPE_SETTING.get(indexSettings.getSettings) == AspenPlugin.StoreType

object AspenPlugin:
  /** The node's own block cache (`None`: `BlockCache.shared`) and the warming limits of its shard directories */
  private final case class NodeCache(cache: Option[BlockCache], prewarm: PrewarmOptions)

  /** The `index.store.type` of indices whose shards are in Aspen */
  val StoreType = "aspen"

  private val log = LogManager.getLogger(classOf[AspenPlugin])

  /** Executes one of the plugin's own actions through the node client `client`, without waiting, as the node's own and
    * not as whatever request's context the calling thread carries (a user's search or refresh, a recovery's).
    * `listener` completes in the system context, not the caller's
    */
  private[elasticsearch] def executeAsNode[Request <: ActionRequest, Response <: ActionResponse]
                                          (client: Client, threadContext: ThreadContext, action: ActionType[Response],
                                           request: Request, listener: ActionListener[Response]): Unit =
    Using.resource(threadContext.stashContext()): _ =>
      threadContext.markAsSystemContext()
      client.execute(action, request, listener)

  private def reportFailure(e: Throwable): Unit =
    log.warn("an Aspen task failed", e)

  /** Daemon threads named `<prefix>-<n>`, so they never keep the JVM alive */
  private def daemonThreads(prefix: String): ThreadFactory =
    val count = AtomicInteger()
    (r: Runnable) =>
      val t = new Thread(r, s"$prefix-${count.incrementAndGet()}")
      t.setDaemon(true)
      t
