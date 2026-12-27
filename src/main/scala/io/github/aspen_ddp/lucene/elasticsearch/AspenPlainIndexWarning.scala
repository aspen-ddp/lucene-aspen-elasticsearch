package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.{ClusterChangedEvent, ClusterStateListener}
import org.elasticsearch.logging.LogManager

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/** With `aspen.cluster_state.enabled`, warns of each index in the cluster state that is not in Aspen: on the elected
  * master, once per index. None gets there past the checks of `AspenEveryIndex`, so it is for a state written before
  * them, and for a way in that they miss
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
          log.warn(s"${AspenEveryIndex.Why}, but index ${index.getIndex} is not in Aspen: it is lost if the disks it " +
            "is on are. Reindex it into a new index, which will be in Aspen, and delete it")
