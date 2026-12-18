package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.lucene.store.Directory
import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.common.util.BigArrays
import org.elasticsearch.core.IOUtils
import org.elasticsearch.index.{Index, IndexSettings, IndexVersion}
import org.elasticsearch.index.engine.EngineConfig
import org.elasticsearch.index.seqno.RetentionLeases
import org.elasticsearch.index.shard.ShardId
import org.elasticsearch.index.store.Store
import org.elasticsearch.index.translog.{ShardTranslogContext, TranslogConfig, TranslogProvider}
import org.elasticsearch.test.DummyShardLock

import java.nio.file.{Files, Path}
import java.util.function.LongSupplier

/** A shard of a one-shard index, its `Store` over `dir`, and a `TranslogConfig` whose path, under a scratch shard
  * directory, the Aspen translog must never create. `dir` is usually an `AspenDirectory`; the fixture does not close it,
  * nor the store (whose close would close `dir`). `close` deletes the scratch directory. Built by hand: Elasticsearch's
  * own helpers for index settings need `ESTestCase`, which these tests leave out
  *
  * @param settings index settings added to the fixture's own
  */
final class ShardFixture(dir: Directory, settings: Settings = Settings.EMPTY) extends AutoCloseable:
  EsLogging.ensure()

  val shardId: ShardId = new ShardId(new Index(ShardFixture.IndexName, ShardFixture.IndexUuid), 0)

  val indexSettings: IndexSettings = new IndexSettings(
    IndexMetadata.builder(ShardFixture.IndexName)
      .settings(Settings.builder()
        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
        .put(IndexMetadata.SETTING_INDEX_UUID, ShardFixture.IndexUuid)
        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
        .put(settings))
      .build(),
    Settings.EMPTY)

  val store: Store = new Store(shardId, indexSettings, dir, new DummyShardLock(shardId))

  /** The shard's directory, as Elasticsearch's shard path */
  val shardPath: Path = Files.createTempDirectory("aspen-shard-scratch")

  /** The translog path Elasticsearch would use, not created: nothing may be written there */
  val translogPath: Path = shardPath.resolve("translog")

  val translogConfig: TranslogConfig =
    new TranslogConfig(shardId, translogPath, indexSettings, BigArrays.NON_RECYCLING_INSTANCE)

  def context: ShardTranslogContext = new ShardTranslogContext(shardId, indexSettings, translogConfig, store)

  /** An engine config holding what a translog reads from it: the shard, its settings, store and translog config, and
    * the suppliers given
    */
  def engineConfig(globalCheckpoint: LongSupplier, primaryTerm: LongSupplier,
                   provider: TranslogProvider): EngineConfig =
    EngineConfig.builder()
      .shardId(shardId)
      .indexSettings(indexSettings)
      .store(store)
      .translogConfig(translogConfig)
      .globalCheckpointSupplier(globalCheckpoint)
      .retentionLeasesSupplier(() => RetentionLeases.EMPTY)
      .primaryTermSupplier(primaryTerm)
      .translogProvider(provider)
      .build()

  /** The files under the translog path, if it exists */
  def translogFiles: Seq[Path] =
    if !Files.exists(translogPath) then
      Seq.empty
    else
      val s = Files.list(translogPath)
      try s.toArray.toSeq.map(_.asInstanceOf[Path])
      finally s.close()

  /** Deletes the scratch shard directory and anything in it */
  override def close(): Unit = IOUtils.rm(shardPath)

object ShardFixture:
  val IndexName = "aspen-index"
  val IndexUuid = "aspen-index-uuid"
