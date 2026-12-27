package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.metadata.{AutoExpandReplicas, IndexMetadata, ProjectMetadata}
import org.elasticsearch.cluster.routing.UnassignedInfo
import org.elasticsearch.cluster.routing.allocation.ExistingShardsAllocator
import org.elasticsearch.common.compress.CompressedXContent
import org.elasticsearch.common.settings.{IndexScopedSettings, Setting, Settings}
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.{IndexMode, IndexModule, IndexSettingProvider, IndexVersion}

import java.time.Instant

/** Opting an index into Aspen: `index.aspen.enabled` selects the `aspen` store type and the `aspen` existing-shards
  * allocator, and they must agree. An Aspen index may have replicas, each a copy-free search replica
  * (`AspenRoleStrategy`), but not auto-expanded ones. See "Opting in and index settings" in
  * docs/superpowers/specs/2026-12-18-store-design.md, and docs/superpowers/specs/2026-12-18-search-replicas-design.md
  */
object AspenStoreSettings:
  /** The name of the `aspen` existing-shards allocator (`AspenShardsAllocator`) */
  val AllocatorName = "aspen"

  private val StoreTypeKey = IndexModule.INDEX_STORE_TYPE_SETTING.getKey
  private[elasticsearch] val AllocatorKey = ExistingShardsAllocator.EXISTING_SHARDS_ALLOCATOR_SETTING.getKey
  private val ReplicasKey = IndexMetadata.SETTING_NUMBER_OF_REPLICAS
  private val AutoExpandKey = IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS
  private val WaitForActiveShardsKey = IndexMetadata.SETTING_WAIT_FOR_ACTIVE_SHARDS.getKey
  private val NodeLeftDelayKey = UnassignedInfo.INDEX_DELAYED_NODE_LEFT_TIMEOUT_SETTING.getKey

  val EnabledWithOtherStoreMessage: String = "index.aspen.enabled requires index.store.type = aspen (or unset), not %s"
  val EnabledWithEmptyStoreMessage: String = "index.aspen.enabled requires index.store.type = aspen (or unset): it " +
    "was set to an empty value or null, which would give the index a local file system store"
  val StoreWithoutEnabledMessage: String = "index.store.type = aspen requires index.aspen.enabled = true"
  val EnabledWithOtherAllocatorMessage: String =
    s"index.aspen.enabled requires $AllocatorKey = $AllocatorName (or unset), not %s"
  val AutoExpandMessage: String = s"index.aspen.enabled indices cannot have $AutoExpandKey (%s): " +
    s"set $ReplicasKey instead"

  /** Why a settings update that takes a mark from an Aspen index is refused; the `%s` are the setting, the value it
    * must keep and the one it would have
    */
  val MarkChangeMessage: String = "%s must stay [%s] on an index.aspen.enabled index, not become [%s]: the index's " +
    "data is in Aspen, and its shards would no longer be recovered from there"

  val SplitOrCloneMessage: String = "index.aspen.enabled indices cannot be split or cloned, nor be the target of one"
  val ShrinkAcrossStoresMessage: String = "a shrink cannot move an index into or out of Aspen: its target must keep " +
    s"the source's index.aspen.enabled, $StoreTypeKey and $AllocatorKey"

  val SeparatedWithoutAspenMessage: String =
    "index.aspen.primary_searchable = false requires index.aspen.enabled = true"
  val SeparatedWithoutReplicasMessage: String = s"index.aspen.primary_searchable = false requires $ReplicasKey of at " +
    "least 1: the primary serves no searches, so only a replica can"

  /** Whether an index keeps its Lucene index and translog in Aspen; fixed at index creation. It has no validator
    * depending on the replica settings: Elasticsearch validates a create request's own settings, with dependencies,
    * before setting providers add theirs. Auto-expanded replicas are refused by `check` and the plugin's update
    * validator instead
    */
  val Enabled: Setting[java.lang.Boolean] =
    // UnmodifiableOnRestore (a fork change): a restore can neither flip it through index_settings nor remove it, so a
    // restored index is Aspen exactly when its snapshot's was
    Setting.boolSetting("index.aspen.enabled", false, Setting.Property.IndexScope, Setting.Property.Final,
      Setting.Property.UnmodifiableOnRestore)

  /** Whether an Aspen index's primary serves searches. When false the index is *separated* (`isSeparated`): its primary
    * only indexes and its replicas only search, on the nodes that take each (`aspen.node.copies`). Fixed at index
    * creation, but a restore may change it, which is how an existing index is separated or joined again: a restored
    * index's shard roles are made afresh. See docs/superpowers/specs/2026-12-25-separated-indexing-and-search-design.md
    */
  val PrimarySearchable: Setting[java.lang.Boolean] =
    Setting.boolSetting("index.aspen.primary_searchable", true, Setting.Property.IndexScope, Setting.Property.Final)

  /** Whether an index of these settings is an Aspen index whose primary serves no searches */
  def isSeparated(settings: Settings): Boolean = !PrimarySearchable.get(settings) && Enabled.get(settings)

  /** Whether `settings` have each of the three settings that make an Aspen index: `index.aspen.enabled`, the store type
    * and the existing-shards allocator
    */
  private def marks(settings: Settings): Seq[Boolean] =
    Seq(Enabled.get(settings).booleanValue,
      IndexModule.INDEX_STORE_TYPE_SETTING.get(settings) == AspenPlugin.StoreType,
      ExistingShardsAllocator.EXISTING_SHARDS_ALLOCATOR_SETTING.get(settings) == AllocatorName)

  /** Whether an index of these settings, its final ones, is a complete Aspen index */
  def isAspen(settings: Settings): Boolean = marks(settings).forall(identity)

  /** The settings, with the values they must have, that an index with `index.aspen.enabled` has lost: none for a
    * complete Aspen index, nor for one that is not in Aspen
    */
  def lostMarks(settings: Settings): Seq[(String, String)] =
    val Seq(enabled, store, allocator) = marks(settings): @unchecked
    if enabled then
      Seq(Option.when(!store)(StoreTypeKey -> AspenPlugin.StoreType),
        Option.when(!allocator)(AllocatorKey -> AllocatorName)).flatten
    else
      Seq.empty

  /** Refuses, on an Aspen index, the settings update that would remove or change its store type or its allocator: its
    * data would stay in Aspen, where nothing would look for it, or a new shard's would be written to a node's disk.
    * `check` lets an unset one pass, for templates, and an update can unset both (the allocator, a private setting,
    * through a wildcard). `index.aspen.enabled` is final, which holds against wildcards too.
    *
    * Neither setting is dynamic, so neither can have an update consumer of its own, but a group can. Its validator runs
    * only when the setting changes, on the master before it accepts an update. So an index that has already lost one is
    * applied as it is, other updates of it pass, and so does one that sets the store type back
    */
  def refuseMarkChanges(updates: IndexScopedSettings): Unit =
    for (setting, needed) <- Seq(IndexModule.INDEX_STORE_TYPE_SETTING -> AspenPlugin.StoreType,
        ExistingShardsAllocator.EXISTING_SHARDS_ALLOCATOR_SETTING -> AllocatorName) do
      updates.addSettingsUpdateConsumer((_: Settings) => (), java.util.List.of(setting), (updated: Settings) =>
        val value = updated.get(setting.getKey)
        if value != needed then
          throw new IllegalArgumentException(MarkChangeMessage.format(setting.getKey, needed, value)))

  /** Refuses a replica count that leaves a separated index with no copy to search */
  def checkReplicas(replicas: Int): Unit =
    if replicas == 0 then
      throw new IllegalArgumentException(SeparatedWithoutReplicasMessage)

  /** Checks the target of a shrink, split or clone (any other index passes): its settings are the source's, then the
    * request's, and no setting provider ran on them. A split or clone involving Aspen is refused. A shrink copies the
    * source's files, so the target must be an Aspen index just as its source is: with any of the three settings that
    * make one, it has all three. A separated target needs a replica
    */
  def checkResize(settings: Settings): Unit =
    if IndexMetadata.INDEX_RESIZE_SOURCE_UUID.exists(settings) then
      val aspen = marks(settings)
      // Elasticsearch gives only a shrink's target nodes to start on; it sets the key to null for the others
      val shrink = settings.hasValue(IndexMetadata.INDEX_SHRINK_INITIAL_RECOVERY_KEY)
      if aspen.contains(true) && !shrink then
        throw new IllegalArgumentException(SplitOrCloneMessage)
      if aspen.contains(true) && aspen.contains(false) then
        throw new IllegalArgumentException(ShrinkAcrossStoresMessage)
      if isSeparated(settings) then
        checkReplicas(IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING.get(settings))

  /** Refuses `index.aspen.primary_searchable: false` on an index that is not an Aspen index */
  private def checkSeparatedIsAspen(settings: Settings): Unit =
    if !PrimarySearchable.get(settings) && !Enabled.get(settings) then
      throw new IllegalArgumentException(SeparatedWithoutAspenMessage)

  /** The longest a search replica goes without polling the primary's index for a new commit or refresh while nothing is
    * announced to it (the fallback for a lost announcement); at least 1s. Dynamic, and read from the live index
    * settings at each use, so a change applies at once
    */
  val ReplicaFallbackPollInterval: Setting[TimeValue] =
    Setting.timeSetting("index.aspen.replica_fallback_poll_interval", TimeValue.timeValueSeconds(30),
      TimeValue.timeValueSeconds(1), Setting.Property.IndexScope, Setting.Property.Dynamic)

  /** Refuses auto-expanded replicas for an Aspen index */
  def checkAutoExpand(autoExpand: AutoExpandReplicas): Unit =
    if autoExpand.enabled then
      throw new IllegalArgumentException(AutoExpandMessage.format(autoExpand.toString))

  /** Whether `settings` hold `key` explicitly with an empty value or null */
  private def explicitlyEmpty(settings: Settings, key: String): Boolean =
    settings.keySet.contains(key) && Option(settings.get(key)).forall(_.isEmpty)

  /** Adds, to a new index whose request and template settings enable Aspen: `index.store.type: aspen`, the `aspen`
    * existing-shards allocator, no node-left delay (replicas reopen in place; nothing to wait for), and no replicas
    * when the request and templates name none (replicas are optional: the primary searches too, and a one-node cluster
    * stays green). A separated index gets 1 replica instead, as only its replicas search, and
    * `index.write.wait_for_active_shards: 0`: Elasticsearch counts only searchable copies there, so its default of 1
    * would stop writes whenever no replica is active. It does not overrule the request or templates: an explicit value
    * wins, and `check` (from `onIndexModule`) and the update validators judge the result; `Enabled` has no validator
    * of its own.
    *
    * It refuses a new index that would be separated without being an Aspen index, or with 0 replicas. Only here are the
    * request's and templates' own settings seen: the temporary index that validates a component or legacy template has
    * a replica count of 0 when the template names none, and lacks what its sibling components set
    */
  val provider: IndexSettingProvider = Provider(everyIndex = false)

  /** `provider` for a cluster whose every index is in Aspen: it takes each for one that enables Aspen, which
    * `AspenEveryIndex.provider` makes it. On a data stream's failure index too, where Elasticsearch drops what other
    * providers add. A composable template under validation gets only what it asks for itself
    */
  val everyIndexProvider: IndexSettingProvider = Provider(everyIndex = true)

  private final class Provider(everyIndex: Boolean) extends IndexSettingProvider:
    override def keepsSettingsOnFailureIndices(): Boolean = everyIndex

    override def affectedSettings(): java.util.Set[String] =
      java.util.Set.of(StoreTypeKey, AllocatorKey, NodeLeftDelayKey, ReplicasKey, WaitForActiveShardsKey)

    override def provideAdditionalSettings(indexName: String, dataStreamName: String, templateIndexMode: IndexMode,
                                           registryInstalledTemplate: Boolean, projectMetadata: ProjectMetadata,
                                           resolvedAt: Instant, indexTemplateAndCreateRequestSettings: Settings,
                                           combinedTemplateMappings: java.util.List[CompressedXContent],
                                           indexVersion: IndexVersion, additionalSettings: Settings.Builder): Unit =
      val asked = indexTemplateAndCreateRequestSettings
      val input =
        if everyIndex then
          Settings.builder().put(asked).put(Enabled.getKey, true).build()
        else
          asked
      checkSeparatedIsAspen(input)
      if isSeparated(input) && input.hasValue(ReplicasKey) then
        checkReplicas(IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING.get(input))
      if Enabled.get(if AspenEveryIndex.isTemplateValidation(indexName) then asked else input) then
        if !input.keySet.contains(StoreTypeKey) then
          additionalSettings.put(StoreTypeKey, AspenPlugin.StoreType)
        additionalSettings.put(AllocatorKey, AllocatorName)
        additionalSettings.put(NodeLeftDelayKey, "0")
        if !input.keySet.contains(ReplicasKey) then
          additionalSettings.put(ReplicasKey, if isSeparated(input) then 1 else 0)
        if isSeparated(input) && !input.keySet.contains(WaitForActiveShardsKey) then
          additionalSettings.put(WaitForActiveShardsKey, "0")

  /** Throws if a restore would give an Aspen index's snapshot a store type or an existing-shards allocator other than
    * `aspen` (through `index_settings` or `ignore_index_settings`, which take the allocator though it is private), or a
    * plain index's store type `aspen` (an index is made an Aspen index only with `index.aspen.enabled` at creation):
    * the index would be created, then fail its shards or not recover them. Run by the plugin's
    * `RestoredIndexMetadataValidator` (a fork hook) before the restore changes anything. `index.aspen.enabled` itself
    * cannot change on a restore (`UnmodifiableOnRestore`). Throws too if the restored index would be separated without
    * being an Aspen index, or without a replica
    *
    * @param snapshot the index's metadata as snapshotted
    * @param restored the index's metadata as it would be restored
    */
  def checkRestore(snapshot: IndexMetadata, restored: IndexMetadata): Unit =
    checkSeparatedIsAspen(restored.getSettings)
    if isSeparated(restored.getSettings) then
      checkReplicas(restored.getNumberOfReplicas)
    if Enabled.get(snapshot.getSettings) then
      val storeType = IndexModule.INDEX_STORE_TYPE_SETTING.get(restored.getSettings)
      if storeType != AspenPlugin.StoreType then
        throw new IllegalArgumentException(RestoreWithOtherStoreMessage.format(storeType))
      val allocator = restored.getSettings.get(AllocatorKey)
      if allocator != AllocatorName then
        throw new IllegalArgumentException(RestoreWithOtherAllocatorMessage.format(allocator))
    else if IndexModule.INDEX_STORE_TYPE_SETTING.get(restored.getSettings) == AspenPlugin.StoreType then
      throw new IllegalArgumentException(RestoreIntoAspenMessage)

  /** Why a restore giving a plain index's snapshot store type `aspen` is refused */
  val RestoreIntoAspenMessage: String = s"$StoreTypeKey [${AspenPlugin.StoreType}] needs ${Enabled.getKey}, which " +
    "only an index's creation sets: a plain index's snapshot cannot be restored into Aspen"

  /** Why a restore changing an Aspen index's store type is refused; `%s` is the restored store type */
  val RestoreWithOtherStoreMessage: String = s"$StoreTypeKey [%s] is not [${AspenPlugin.StoreType}]: an " +
    s"${Enabled.getKey} index keeps $StoreTypeKey [${AspenPlugin.StoreType}] on restore"

  /** Why a restore changing an Aspen index's allocator is refused; `%s` is the restored allocator */
  val RestoreWithOtherAllocatorMessage: String = s"$AllocatorKey [%s] is not [$AllocatorName]: an " +
    s"${Enabled.getKey} index keeps $AllocatorKey [$AllocatorName] on restore"

  /** Throws unless an index's settings agree with `index.aspen.enabled`, and refuses auto-expanded replicas on an
    * Aspen index. For a new index those are its final settings, with the provider's values; an index template's
    * validation may build a temporary index without the provider's values, so an unset store type and allocator are
    * accepted (the provider fills them in when an index is created from the template, and `refuseMarkChanges` keeps an
    * update from removing them), while an explicitly empty store type is refused, as it would override the provider's.
    * What a separated index requires is not checked here, for the same reason, but by the provider, the replica count's
    * update validator and `checkRestore`
    */
  def check(settings: Settings): Unit =
    val enabled = Enabled.get(settings)
    val storeType = IndexModule.INDEX_STORE_TYPE_SETTING.get(settings)
    if enabled && explicitlyEmpty(settings, StoreTypeKey) then
      throw new IllegalArgumentException(EnabledWithEmptyStoreMessage)
    if enabled && storeType.nonEmpty && storeType != AspenPlugin.StoreType then
      throw new IllegalArgumentException(EnabledWithOtherStoreMessage.format(storeType))
    if !enabled && storeType == AspenPlugin.StoreType then
      throw new IllegalArgumentException(StoreWithoutEnabledMessage)
    val allocator = Option(settings.get(AllocatorKey))
    if enabled then
      allocator.filter(_ != AllocatorName).foreach: a =>
        throw new IllegalArgumentException(EnabledWithOtherAllocatorMessage.format(a))
      checkAutoExpand(IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING.get(settings))
