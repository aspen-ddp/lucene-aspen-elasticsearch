package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.Prewarm

import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.index.TieredMergePolicy
import org.apache.lucene.search.{IndexSearcher, ReferenceManager}
import org.apache.lucene.search.similarities.BM25Similarity
import org.apache.lucene.store.Directory
import org.elasticsearch.TransportVersion
import org.elasticsearch.action.bulk.BulkItemRequest
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.cluster.ClusterModule
import org.elasticsearch.cluster.routing.SplitShardCountSummary
import org.elasticsearch.common.bytes.{BytesArray, BytesReference}
import org.elasticsearch.common.compress.CompressedXContent
import org.elasticsearch.common.lucene.Lucene
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.common.util.BigArrays
import org.elasticsearch.common.xcontent.LoggingDeprecationHandler
import org.elasticsearch.core.TimeValue
import org.elasticsearch.escf.{EscfBatch, EscfEncoder}
import org.elasticsearch.features.NodeFeature
import org.elasticsearch.index.{IndexModule, IndexSettings, VersionType}
import org.elasticsearch.index.analysis.IndexAnalyzers
import org.elasticsearch.index.codec.CodecService
import org.elasticsearch.index.engine.{Engine, EngineBatch, EngineConfig, IndexOperationBatch, MergeMetrics,
  TranslogHandler}
import org.elasticsearch.common.lucene.uid.Versions
import org.elasticsearch.index.mapper.{BatchMappingContext, MapperMetrics, MapperService, SourceFieldMapper,
  SourceToParse}
import org.elasticsearch.index.seqno.{RetentionLeases, SequenceNumbers}
import org.elasticsearch.index.shard.{EngineResetLock, IndexShard, ShardId}
import org.elasticsearch.index.similarity.SimilarityService
import org.elasticsearch.sourcebatch.MappedColumns
import org.elasticsearch.index.translog.Translog
import org.elasticsearch.indices.IndicesModule
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService
import org.elasticsearch.threadpool.ThreadPool
import org.elasticsearch.transport.BytesRefRecycler
import org.elasticsearch.xcontent.{NamedXContentRegistry, XContentParserConfiguration, XContentType}

import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import java.util.function.Function
import scala.concurrent.duration.Duration
import scala.jdk.CollectionConverters.*
import scala.util.Using

/** Elasticsearch's `InternalEngine`, made by `AspenEngineFactory`, over a shard whose store is `dir` (usually an
  * `AspenDirectory`, or a wrapper over one), with `provider` as its translog provider. The engine config follows
  * `EngineTestCase.config`, built by hand because `EngineTestCase` needs `ESTestCase`, which these tests leave out:
  * Lucene's `TieredMergePolicy`, `StandardAnalyzer`, `BM25Similarity` and the default codec, a mapper service with an
  * empty mapping, and the global checkpoint supplied by `globalCheckpoint` instead of a `ReplicationTracker`. `close`
  * deletes the scratch shard directory; the engines and `dir` are the caller's to close
  *
  * @param durability the index's `index.translog.durability`: with `REQUEST`, `index` syncs before it returns, as a
  *                   write action does before acknowledging
  * @param settings   index settings added to the fixture's own
  */
final class EngineFixture(dir: Directory, val threadPool: ThreadPool, durability: Translog.Durability,
                          val provider: AspenTranslogProvider = AspenTranslogProvider(),
                          settings: Settings = Settings.EMPTY) extends AutoCloseable:
  val shard: ShardFixture = ShardFixture(dir,
    Settings.builder().put(IndexSettings.INDEX_TRANSLOG_DURABILITY_SETTING.getKey, durability.name).put(settings)
      .build())

  /** The global checkpoint the engine sees */
  val globalCheckpoint: AtomicLong = AtomicLong(SequenceNumbers.NO_OPS_PERFORMED)
  val primaryTerm: AtomicLong = AtomicLong(1L)

  /** The reasons and causes the engines reported failing with */
  val failures: ConcurrentLinkedQueue[(String, Exception)] = new ConcurrentLinkedQueue()

  val mapperService: MapperService = EngineFixture.mapperService(shard.indexSettings)

  /** A new shard: an empty index associated with a new translog history in Aspen */
  def bootstrap(): Unit =
    shard.store.createEmpty()
    val uuid = provider.createEmptyTranslog(shard.context, SequenceNumbers.NO_OPS_PERFORMED, primaryTerm.get, null)
    shard.store.associateIndexWithNewTranslog(uuid)

  def config: EngineConfig = configured(promotable = true, warmer = null, java.util.List.of())

  /** The config of a search replica's engine on the shard (not promotable to primary), warming each new reader with
    * `warmer` (none if null), with `refreshListeners` as its external refresh listeners
    */
  def searchConfig(warmer: Engine.Warmer = null,
                   refreshListeners: Seq[ReferenceManager.RefreshListener] = Nil): EngineConfig =
    configured(promotable = false, warmer, java.util.List.copyOf(refreshListeners.asJava))

  private def configured(promotable: Boolean, warmer: Engine.Warmer,
                         externalRefreshListeners: java.util.List[ReferenceManager.RefreshListener]): EngineConfig =
    EngineConfig.builder()
      .shardId(shard.shardId)
      .threadPool(threadPool)
      .indexSettings(shard.indexSettings)
      .warmer(warmer)
      .store(shard.store)
      .mergePolicy(new TieredMergePolicy())
      .analyzer(new StandardAnalyzer())
      .similarity(new BM25Similarity())
      .codecProvider(new CodecService(null, BigArrays.NON_RECYCLING_INSTANCE, null))
      .eventListener(new Engine.EventListener:
        override def onFailedEngine(reason: String, e: Exception): Unit = failures.add((reason, e)): Unit)
      .queryCache(IndexSearcher.getDefaultQueryCache)
      .queryCachingPolicy(IndexSearcher.getDefaultQueryCachingPolicy)
      .translogConfig(shard.translogConfig)
      .flushMergesAfter(TimeValue.timeValueMinutes(5))
      .externalRefreshListener(externalRefreshListeners)
      .internalRefreshListener(java.util.List.of())
      .indexSort(null)
      .circuitBreakerService(new NoneCircuitBreakerService())
      .globalCheckpointSupplier(() => globalCheckpoint.get)
      .retentionLeasesSupplier(() => RetentionLeases.EMPTY)
      .primaryTermSupplier(() => primaryTerm.get)
      .snapshotCommitSupplier(IndexModule.DEFAULT_SNAPSHOT_COMMIT_SUPPLIER)
      .relativeTimeInNanosSupplier(() => System.nanoTime())
      .indexCommitListener(null)
      .promotableToPrimary(promotable)
      .mapperService(mapperService)
      .engineResetLock(new EngineResetLock())
      .mergeMetrics(MergeMetrics.NOOP)
      .indexDeletionPolicyWrapper(Function.identity())
      .translogProvider(provider)
      .build()

  /** Opens a search replica's engine on the shard through `AspenEngineFactory`, flushing its primary by `flushPrimary`
    * and waking it by `wakePrimary`
    */
  def newSearchEngine(warmer: Engine.Warmer = null,
                      refreshListeners: Seq[ReferenceManager.RefreshListener] = Nil,
                      flushPrimary: AspenEngineFactory.FlushPrimary = AspenEngineFactory.NoFlushPrimary,
                      wakePrimary: AspenEngineFactory.WakePrimary = AspenEngineFactory.NoWakePrimary): Engine =
    AspenEngineFactory(flushPrimary = flushPrimary, wakePrimary = wakePrimary)
      .newReadWriteEngine(searchConfig(warmer, refreshListeners))

  /** Opens an engine on the shard through `AspenEngineFactory`, its translog recovery still pending; a primary engine
    * warms through `warm`, has one search copy (allocation id `copy`) or none as `hasSearchCopy` answers, announces
    * each published point's (primary term, version) through `announce`, called by a send that then ends at once, and
    * asks its copy to be held back through `ask`, which by default refuses
    */
  def newEngine(warm: AspenPrimaryEngine.Warm = Prewarm.warm, hasSearchCopy: () => Boolean = () => true,
                announce: (Long, Long) => Unit = (_, _) => (),
                ask: (String, HoldBackAnswer => Unit) => Unit = EngineFixture.Refusing): Engine =
    val send: AspenEngineFactory.Send = (_, term, version, done) =>
      try announce(term, version)
      finally done()
    val searchCopies = (_: ShardId) => Some(if hasSearchCopy() then Set("copy") else Set.empty[String])
    AspenEngineFactory(warm, searchCopies, send, ask = (_, copy, answer) => ask(copy, answer))
      .newReadWriteEngine(config)

  /** Opens an engine on the shard through `AspenEngineFactory` and recovers it from its translog, as
    * `EngineTestCase.createEngine` does; a primary engine is made as by `newEngine`
    */
  def openEngine(warm: AspenPrimaryEngine.Warm = Prewarm.warm, hasSearchCopy: () => Boolean = () => true,
                 announce: (Long, Long) => Unit = (_, _) => (),
                 ask: (String, HoldBackAnswer => Unit) => Unit = EngineFixture.Refusing): Engine =
    val engine = newEngine(warm, hasSearchCopy, announce, ask)
    try
      engine.recoverFromTranslog(new TranslogHandler(mapperService), Long.MaxValue)
      engine
    catch
      case e: Throwable =>
        engine.close()
        throw e

  /** Indexes a document on the primary, as `IndexShard` prepares one */
  def index(engine: Engine, id: String, source: String = "{}"): Engine.IndexResult =
    val op = IndexShard.prepareIndex(mapperService, new SourceToParse(id, new BytesArray(source), XContentType.JSON),
      SequenceNumbers.UNASSIGNED_SEQ_NO, primaryTerm.get, Versions.MATCH_ANY, VersionType.INTERNAL,
      Engine.Operation.Origin.PRIMARY, -1L, false, SequenceNumbers.UNASSIGNED_SEQ_NO, 0L, System.nanoTime())
    val result = engine.index(op)
    Option(result.getFailure).foreach(e => throw e)
    acknowledge(engine, result.getTranslogLocation)
    result

  /** Indexes `docs` (id and source) as one batch on the primary, built as `InternalEngineTests.engineBatch` builds one
    * (the metadata mappers, and a `_source` column by hand), but from bulk items, as the bulk action does
    */
  def indexBatch(engine: Engine, docs: Seq[(String, String)]): Seq[Engine.IndexResult] =
    val sources = docs.map((_, source) => new BytesArray(source): BytesReference)
    val items = docs.zipWithIndex.map: (doc, i) =>
      new BulkItemRequest(i, new IndexRequest(ShardFixture.IndexName).id(doc._1).source(doc._2, XContentType.JSON))
    val escf = Using.resource(EscfEncoder.encode(sources.asJava, XContentType.JSON)): encoded =>
      EscfBatch.parse(new BytesArray(BytesReference.toBytes(encoded.data())), () => ())
    val batch = IndexOperationBatch.initFromBulk(items.toArray, 0, items.size, escf, shard.indexSettings.getMode,
      Engine.Operation.Origin.PRIMARY, primaryTerm.get, System.nanoTime(), null)
    val context = new BatchMappingContext(batch, mapperService.mappingLookup(), shard.indexSettings,
      BytesRefRecycler.NON_RECYCLING_INSTANCE)
    val metadataMappers = mapperService.mappingLookup().getMapping.getSortedMetadataMappers
    metadataMappers.foreach(_.preColumnarParse(context))
    metadataMappers.foreach(_.postColumnarParse(context))
    context.addColumn(MappedColumns.binaryColumn(sources.map(_.toBytesRef).toArray, SourceFieldMapper.NAME,
      SourceFieldMapper.Defaults.FIELD_TYPE))
    val results = engine.indexBatch(new EngineBatch(batch, context.columns())).asScala.toSeq
    results.foreach(r => Option(r.getFailure).foreach(e => throw e))
    results.lastOption.foreach(r => acknowledge(engine, r.getTranslogLocation))
    results

  /** With `REQUEST` durability, waits for `location` to be synced, as a write action does before acknowledging */
  private def acknowledge(engine: Engine, location: Translog.Location): Unit =
    if durability == Translog.Durability.REQUEST then sync(engine, location)

  /** Waits for `engine` to sync `location`, through its async sync, as `IndexShard.syncAfterWrite` does */
  def sync(engine: Engine, location: Translog.Location): Unit =
    syncing(engine, location).get(60, TimeUnit.SECONDS): Unit

  /** `engine`'s sync of `location`, completing once it is durable */
  def syncing(engine: Engine, location: Translog.Location): CompletableFuture[Unit] =
    val done = new CompletableFuture[Unit]()
    engine.asyncEnsureTranslogSynced(location, e => if e == null then done.complete(()) else done.completeExceptionally(e))
    done

  /** Whether a get of `id` finds it: a realtime one, which reads the translog, unless `realtime` is false */
  def found(engine: Engine, id: String, realtime: Boolean = true): Boolean =
    val result = engine.get(new Engine.Get(realtime, realtime, id), mapperService.mappingLookup(),
      mapperService.documentParser(), SplitShardCountSummary.IRRELEVANT, s => s)
    try result.exists()
    finally result.close()

  override def close(): Unit = shard.close()

object EngineFixture:
  /** An ask every search copy refuses, to be asked again at the next scheduled refresh */
  val Refusing: (String, HoldBackAnswer => Unit) => Unit = (_, answer) => answer(HoldBackAnswer.Refuse(Duration.Zero))

  val XContentRegistry: NamedXContentRegistry = new NamedXContentRegistry(ClusterModule.getNamedXWriteables)

  /** A mapper service with an empty mapping, made as `TranslogHandler` makes its own */
  def mapperService(indexSettings: IndexSettings): MapperService =
    val analyzers: IndexAnalyzers = (_, _) => Lucene.STANDARD_ANALYZER
    val service = new MapperService(
      () => TransportVersion.current(),
      (_: NodeFeature) => true,
      indexSettings,
      analyzers,
      XContentParserConfiguration.EMPTY.withRegistry(XContentRegistry)
        .withDeprecationHandler(LoggingDeprecationHandler.INSTANCE),
      new SimilarityService(indexSettings, null, java.util.Map.of()),
      new IndicesModule(java.util.List.of()).getMapperRegistry,
      () => null,
      () => false,
      null,
      _ => throw new UnsupportedOperationException("no bitset filter cache in these tests"),
      MapperMetrics.NOOP,
      null,
      null)
    service.merge(MapperService.SINGLE_MAPPING_NAME, new CompressedXContent("{}"), MapperService.MergeReason.MAPPING_UPDATE)
    service
