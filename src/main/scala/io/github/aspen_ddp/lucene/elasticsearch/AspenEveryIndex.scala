package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.{ActionListener, ActionRequest, ActionResponse}
import org.elasticsearch.action.admin.indices.dangling.import_index.{ImportDanglingIndexRequest,
  TransportImportDanglingIndexAction}
import org.elasticsearch.action.support.{ActionFilterChain, MappedActionFilter}
import org.elasticsearch.cluster.metadata.{IndexMetadata, MetadataIndexTemplateService, ProjectMetadata}
import org.elasticsearch.cluster.routing.allocation.ExistingShardsAllocator
import org.elasticsearch.common.compress.CompressedXContent
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.{Index, IndexMode, IndexModule, IndexSettingProvider, IndexVersion}
import org.elasticsearch.index.shard.IndexEventListener
import org.elasticsearch.tasks.Task

import java.time.Instant

/** What makes every index of a cluster that keeps its state in Aspen (`aspen.cluster_state.enabled`, "the mode") an
  * Aspen index: such a cluster is recovered from Aspen alone, and an index on local disks would be lost with them. New
  * indices get the settings of an Aspen index, and any other way to an index outside Aspen is refused. `AspenPlugin`
  * uses all of it in the mode, and none without. See "Every index in Aspen" in docs/Design.md
  */
private[elasticsearch] object AspenEveryIndex:
  private val Mode = AspenNodeSettings.ClusterStateEnabled.getKey
  private val EnabledKey = AspenStoreSettings.Enabled.getKey
  private val StoreTypeKey = IndexModule.INDEX_STORE_TYPE_SETTING.getKey
  private val AllocatorKey = ExistingShardsAllocator.EXISTING_SHARDS_ALLOCATOR_SETTING.getKey
  private val AutoExpandKey = IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS

  /** The setting of the indices that cross-cluster replication writes, in x-pack */
  private val FollowerKey = "index.xpack.ccr.following_index"

  /** How each refusal, and `AspenPlainIndexWarning`, begins */
  val Why: String = s"$Mode is true, which keeps every index of the cluster in Aspen"

  private def refuse(what: String): Nothing = throw new IllegalArgumentException(s"$Why: $what")

  /** Whether the provider is asked about a composable template, and not about an index */
  def isTemplateValidation(indexName: String): Boolean = indexName == MetadataIndexTemplateService.VALIDATE_INDEX_NAME

  /** Makes every new index an Aspen index whose replicas never expand by themselves, whatever templates, requests and
    * system index descriptors say. `AspenStoreSettings.everyIndexProvider` adds the other settings of an Aspen index;
    * they are two providers, as that one leaves the last word to templates and requests. `auto_expand_replicas` is
    * written even where nobody asks for it, so that an update which preserves existing values, as enrich makes, keeps
    * it false.
    *
    * An explicit choice of another store is refused, not overruled, so that whoever made it learns of it: in a
    * composable template too, when that is put. To such a template it adds nothing: there Elasticsearch lets the
    * template's values win over these, and one that expands replicas would be refused
    */
  val provider: IndexSettingProvider = new IndexSettingProvider:
    override def affectedSettings(): java.util.Set[String] = java.util.Set.of(EnabledKey, AutoExpandKey)

    override def overrulesTemplateAndRequestSettings(): Boolean = true

    override def keepsSettingsOnFailureIndices(): Boolean = true

    override def provideAdditionalSettings(indexName: String, dataStreamName: String, templateIndexMode: IndexMode,
                                           registryInstalledTemplate: Boolean, projectMetadata: ProjectMetadata,
                                           resolvedAt: Instant, indexTemplateAndCreateRequestSettings: Settings,
                                           combinedTemplateMappings: java.util.List[CompressedXContent],
                                           indexVersion: IndexVersion, additionalSettings: Settings.Builder): Unit =
      val input = indexTemplateAndCreateRequestSettings
      if input.hasValue(EnabledKey) && !AspenStoreSettings.Enabled.get(input) then
        refuse(s"$EnabledKey cannot be false")
      // Unlike a null for index.aspen.enabled, one for the store type would take the provided value away. The third
      // setting of an Aspen index, the allocator, is private: no request or template can have it
      if input.keySet.contains(StoreTypeKey) && input.get(StoreTypeKey) != AspenPlugin.StoreType then
        refuse(s"$StoreTypeKey must be [${AspenPlugin.StoreType}] or left out, not [${input.get(StoreTypeKey)}]")
      if !isTemplateValidation(indexName) then
        additionalSettings.put(EnabledKey, true)
        additionalSettings.put(AutoExpandKey, "false")

  /** Refuses a new index that is not an Aspen index, on the master, when its final settings are known and before it is
    * in the cluster state. No provider runs on the target of a resize, which is what this is for, but it holds for any
    * index that a request creates. Not for a restored one (`checkRestore`)
    */
  val creationCheck: IndexEventListener = new IndexEventListener:
    override def beforeIndexAddedToCluster(index: Index, indexSettings: Settings): Unit =
      if !AspenStoreSettings.isAspen(indexSettings) then
        refuse(s"index [${index.getName}] would be on local disks, as the settings it was given, or took from the " +
          "index it copies, are not those of an Aspen index")

  /** Refuses a restore unless it gives an Aspen index that works: only an Aspen index's snapshot does, and only with
    * the settings that made it one. Mounting a searchable snapshot and following another cluster's index are restores.
    * Run before `AspenStoreSettings.checkRestore`, whose parameters these are
    */
  def checkRestore(snapshot: IndexMetadata, restored: IndexMetadata): Unit =
    val settings = restored.getSettings
    if !AspenStoreSettings.Enabled.get(snapshot.getSettings) then
      refuse("the index was not in Aspen when its snapshot was taken, and a restore cannot move it there. Restore it " +
        "in another cluster and reindex it from there")
    if settings.getAsBoolean(FollowerKey, false) then
      refuse("an index in Aspen cannot be the follower of cross-cluster replication, which needs an engine of its own")
    if !AspenStoreSettings.isAspen(settings) then
      refuse(s"a restore must keep $StoreTypeKey [${AspenPlugin.StoreType}] and $AllocatorKey " +
        s"[${AspenStoreSettings.AllocatorName}], but would give the index [${settings.get(StoreTypeKey)}] and " +
        s"[${settings.get(AllocatorKey)}]")
    AspenStoreSettings.checkAutoExpand(IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING.get(settings))

  /** Refuses the import of a dangling index: its data is on a node's disk */
  object DanglingImportFilter extends MappedActionFilter:
    override def actionName(): String = TransportImportDanglingIndexAction.TYPE.name

    override def apply[Request <: ActionRequest, Response <: ActionResponse](
        task: Task, action: String, request: Request, listener: ActionListener[Response],
        chain: ActionFilterChain[Request, Response]): Unit =
      val uuid = request match
        case r: ImportDanglingIndexRequest => s" [${r.getIndexUUID}]"
        case _ => ""
      listener.onFailure(new IllegalArgumentException(s"$Why: the dangling index$uuid cannot be imported, " +
        "as it is on a node's local disk"))
