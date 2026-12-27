package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.{ClusterChangedEvent, ClusterStateListener}
import org.elasticsearch.logging.LogManager

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/** With `aspen.cluster_state.enabled`, warns of each index in the cluster state that is not in Aspen: on the elected
  * master, once per index. The checks of `AspenEveryIndex` and `AspenStoreSettings` refuse every way known to make one
  * (creation, resize, restore, dangling import, settings update), so it is for a state written before the cluster had
  * them, and for a way that they miss. An index can also have `index.aspen.enabled` and lack the store type or the
  * allocator: its data may be in Aspen, but is not recovered from there
  */
private[elasticsearch] final class AspenPlainIndexWarning extends ClusterStateListener:
  private val log = LogManager.getLogger(classOf[AspenPlainIndexWarning])

  /** The UUIDs of the indices warned of */
  private val warned = ConcurrentHashMap.newKeySet[String]()

  override def clusterChanged(event: ClusterChangedEvent): Unit =
    val becameMaster = !event.previousState.nodes.isLocalNodeElectedMaster
    if event.localNodeMaster && (becameMaster || event.metadataChanged) then
      for
        project <- event.state.metadata.projects.values.asScala
        index <- project.indices.values.asScala
      do
        if !AspenStoreSettings.isAspen(index.getSettings) && warned.add(index.getIndexUUID) then
          val fault =
            if AspenStoreSettings.Enabled.get(index.getSettings) then
              "lacks the store type or the existing-shards allocator of an index in Aspen: its shards may not be " +
                "recovered"
            else
              "is not in Aspen: it is lost if the disks it is on are"
          log.warn(s"${AspenEveryIndex.Why}, but index ${index.getIndex} $fault. Reindex it into a new index, which " +
            "will be in Aspen, and delete it")
