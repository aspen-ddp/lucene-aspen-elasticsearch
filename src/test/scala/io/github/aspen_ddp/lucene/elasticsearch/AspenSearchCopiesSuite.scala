package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.{ClusterName, ClusterState}
import org.elasticsearch.cluster.metadata.{IndexMetadata, Metadata}
import org.elasticsearch.cluster.routing.{IndexRoutingTable, RecoveryPriority, RecoverySource, RoutingTable,
  ShardRouting, UnassignedInfo}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.IndexVersion
import org.elasticsearch.index.shard.ShardId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class AspenSearchCopiesSuite extends AnyFunSuite with Matchers:
  EsLogging.ensure()

  private val meta = IndexMetadata.builder("aspen")
    .settings(Settings.builder()
      .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
      .put(IndexMetadata.SETTING_INDEX_UUID, "aspen-uuid")
      .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
      .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1))
    .build()
  private val shardId = new ShardId(meta.getIndex, 0)
  private val expectedSize: Long = ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE

  /** An unassigned copy of shard 0, built as the master builds one */
  private def unassigned(primary: Boolean, role: ShardRouting.Role): ShardRouting =
    val source =
      if primary then RecoverySource.EmptyStoreRecoverySource.INSTANCE
      else RecoverySource.PeerRecoverySource.INSTANCE
    ShardRouting.newUnassigned(shardId, primary, source,
      new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"), role, RecoveryPriority.UNASSIGNED_NEW_PRIMARY)

  private def started(copy: ShardRouting, node: String): ShardRouting =
    copy.initialize(node, null, expectedSize).moveToStarted(expectedSize)

  private val primary = started(unassigned(true, ShardRouting.Role.DEFAULT), "n0")

  /** A state holding shard 0 of `aspen` with its started primary on `n0` and `replicas` */
  private def state(replicas: ShardRouting*): ClusterState =
    val table = replicas.foldLeft(IndexRoutingTable.builder(meta.getIndex).addShard(primary))(_.addShard(_)).build()
    ClusterState.builder(ClusterName.DEFAULT).metadata(Metadata.builder().put(meta, false))
      .routingTable(RoutingTable.builder().add(table)).build()

  private def searchCopy: ShardRouting = unassigned(false, ShardRouting.Role.SEARCH_ONLY)

  test("a shard with only its primary has no search copy"):
    AspenSearchCopies.exist(state(), shardId) shouldBe false

  test("an unassigned search copy does not count: it reads nothing"):
    AspenSearchCopies.exist(state(searchCopy), shardId) shouldBe false

  test("an initializing search copy counts, so a replica being recovered wakes the primary"):
    AspenSearchCopies.exist(state(searchCopy.initialize("n1", null, expectedSize)), shardId) shouldBe true

  test("a started search copy counts"):
    AspenSearchCopies.exist(state(started(searchCopy, "n1")), shardId) shouldBe true

  test("a relocating search copy counts"):
    val relocating = started(searchCopy, "n1").relocate("n2", expectedSize, RecoveryPriority.RELOCATE_REBALANCING)
    AspenSearchCopies.exist(state(relocating), shardId) shouldBe true

  test("a promotable (DEFAULT) replica is no search copy"):
    val replica = started(unassigned(false, ShardRouting.Role.DEFAULT), "n1")
    AspenSearchCopies.exist(state(replica), shardId) shouldBe false

  test("a shard id past the index's shard count counts as having a search copy"):
    AspenSearchCopies.exist(state(), new ShardId(meta.getIndex, 1)) shouldBe true

  test("an index recreated under the same name (another uuid) counts as having a search copy"):
    AspenSearchCopies.exist(state(), new ShardId("aspen", "other-uuid", 0)) shouldBe true

  test("a shard missing from the state has no known assigned copies"):
    AspenSearchCopies.assigned(ClusterState.EMPTY_STATE, shardId) shouldBe None
    AspenSearchCopies.assigned(state(), new ShardId(meta.getIndex, 1)) shouldBe None

  test("an unassigned search copy is not among the assigned ones"):
    AspenSearchCopies.assigned(state(searchCopy), shardId) shouldBe Some(Seq.empty)

  test("a relocating search copy is assigned twice: its source and its target"):
    val relocating = started(searchCopy, "n1").relocate("n2", expectedSize, RecoveryPriority.RELOCATE_REBALANCING)
    val ids = AspenSearchCopies.assigned(state(relocating), shardId).get.map(_.allocationId.getId)
    ids should contain theSameElementsAs
      Seq(relocating.allocationId.getId, relocating.getTargetRelocatingShard.allocationId.getId)
    ids.distinct should have size 2
