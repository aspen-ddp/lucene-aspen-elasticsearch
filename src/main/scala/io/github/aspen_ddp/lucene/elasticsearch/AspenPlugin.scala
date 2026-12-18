package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.index.{IndexModule, IndexSettings}
import org.elasticsearch.index.engine.EngineFactory
import org.elasticsearch.index.translog.TranslogProvider
import org.elasticsearch.plugins.{EnginePlugin, Plugin}

import java.util.Optional

/** The plugin that stores shards of Aspen indices in Aspen through lucene-aspen. Its parts (the translog, the store,
  * replicas, allocation, caches and tiers) are added stage by stage: see docs/Design.md. For an index whose
  * `index.store.type` is `aspen` it supplies the engine factory and the translog provider; for any other index,
  * nothing, so Elasticsearch's own apply
  */
class AspenPlugin extends Plugin with EnginePlugin:
  LinkageCheck.run()

  private lazy val engineFactory = AspenEngineFactory()
  private lazy val translogProvider = AspenTranslogProvider()

  override def getEngineFactory(indexSettings: IndexSettings): Optional[EngineFactory] =
    if isAspen(indexSettings) then Optional.of(engineFactory) else Optional.empty()

  override def getTranslogProvider(indexSettings: IndexSettings): Optional[TranslogProvider] =
    if isAspen(indexSettings) then Optional.of(translogProvider) else Optional.empty()

  private def isAspen(indexSettings: IndexSettings): Boolean =
    IndexModule.INDEX_STORE_TYPE_SETTING.get(indexSettings.getSettings) == AspenPlugin.StoreType

object AspenPlugin:
  /** The `index.store.type` of indices whose shards are in Aspen */
  val StoreType = "aspen"
