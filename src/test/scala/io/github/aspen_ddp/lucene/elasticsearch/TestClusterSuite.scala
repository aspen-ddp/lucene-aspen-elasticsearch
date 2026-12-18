package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.admin.cluster.node.info.PluginsAndModules
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.engine.InternalEngine
import org.elasticsearch.index.translog.LocalTranslogProvider
import org.elasticsearch.indices.IndicesService

import scala.jdk.CollectionConverters.*

class TestClusterSuite extends AspenElasticsearchSuite:
  test("a two-node cluster loads the plugin, and indexes and searches an ordinary index"):
    withCluster(2): cluster =>
      val info = cluster.client().admin().cluster().prepareNodesInfo().setPlugins(true).get()
      assert(info.getNodes.size == 2)
      assert(info.getNodes.asScala.forall(_.getInfo(classOf[PluginsAndModules]).getPluginInfos.asScala
        .exists(_.descriptor.getName == classOf[AspenPlugin].getName)))
      cluster.client().admin().indices().prepareCreate("plain")
        .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 1)).get()
      cluster.waitForGreen("plain")
      cluster.client().prepareIndex("plain").setId("1").setSource("f", "v")
        .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get()
      assert(cluster.client(1).prepareSearch("plain").get().getHits.getTotalHits.value() == 1)
      // Review Focus 5: with the plugin installed, an ordinary index's shards get Elasticsearch's own translog and engine
      val shards = cluster.running.flatMap: i =>
        cluster.node(i).injector().getInstance(classOf[IndicesService]).asScala.flatMap(_.asScala)
      assert(shards.size == 2)
      assert(shards.forall(_.getTranslogProvider eq LocalTranslogProvider.INSTANCE))
      assert(shards.forall(_.getEngineOrNull.getClass == classOf[InternalEngine]))
