package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.{ClusterChangedEvent, ClusterStateListener}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.logging.LogManager

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/** With `aspen.cluster_state.enabled`, warns of each index in the cluster state that is not in Aspen: on the elected
  * master, once per index. The checks of `AspenEveryIndex` and `AspenStoreSettings` refuse every way known to make one
  * (creation, resize, restore, dangling import, settings update), so it is for a state written before the cluster had
  * them, and for a way that they miss. An index can also have `index.aspen.enabled` and lack the store type or the
  * allocator: its data is in Aspen, but its shards are not recovered from there. The warning then says how to get them
  * back, as the advice for a plain index, to delete it, would delete the only copy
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
          log.warn(s"${AspenEveryIndex.Why}, but index ${index.getIndex} ${fault(index.getSettings)}")

  /** What is wrong with an index of these settings, and what to do */
  private def fault(settings: Settings): String =
    val lost = AspenStoreSettings.lostMarks(settings)
    if lost.isEmpty then
      "is not in Aspen: it is lost if the disks it is on are. Reindex it into a new index, which will be in Aspen, " +
        "and delete it"
    else
      val remedies = lost.map: (key, value) =>
        if key == AspenStoreSettings.AllocatorKey then
          s"$key is private, so no update can set it. For each primary that is not active, first make sure that the " +
            "node that last held the primary is stopped or back in the cluster, as two live primaries can lose " +
            "acknowledged updates. Then start it with the reroute command allocate_stale_primary, with " +
            "accept_data_loss: true, on a node that had it. If no node has it, leave the index as it is. NEVER use " +
            "allocate_empty_primary: it erases the data in Aspen. Once every primary is active, snapshot the index " +
            s"and restore it under another name, with $key: $value in index_settings. Delete this one only once the " +
            "restored one is green and has every document."
        else
          s"Set $key to $value by an update of its settings, with reopen=true or while it is closed."
      s"has ${AspenStoreSettings.Enabled.getKey} but lacks ${lost.map((k, v) => s"$k: $v").mkString(" and ")}. Its " +
        "data is in Aspen, but its shards are not recovered from there: do NOT delete it or reindex it, as deleting " +
        "it deletes the data, and a reindex copies nothing from shards that are not active. To bring it back: " +
        remedies.mkString(" ")
