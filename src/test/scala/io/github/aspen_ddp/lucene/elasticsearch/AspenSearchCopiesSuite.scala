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

  /** The allocation ids of the assigned search copies of shard 0 in a state with `replicas` */
  private def assignedIds(replicas: ShardRouting*): Option[Seq[String]] =
    AspenSearchCopies.assigned(state(replicas*), shardId).map(_.map(_.allocationId.getId))

  test("a shard with only its primary has no search copy"):
    assignedIds() shouldBe Some(Seq.empty)

  test("an unassigned search copy is not among the assigned ones: it reads nothing"):
    assignedIds(searchCopy) shouldBe Some(Seq.empty)

  test("an initializing search copy is assigned, so a replica being recovered makes the primary refresh"):
    val copy = searchCopy.initialize("n1", null, expectedSize)
    assignedIds(copy) shouldBe Some(Seq(copy.allocationId.getId))

  test("a started search copy is assigned"):
    val copy = started(searchCopy, "n1")
    assignedIds(copy) shouldBe Some(Seq(copy.allocationId.getId))

  test("a relocating search copy is assigned twice: its source and its target"):
    val relocating = started(searchCopy, "n1").relocate("n2", expectedSize, RecoveryPriority.RELOCATE_REBALANCING)
    val ids = assignedIds(relocating).get
    ids should contain theSameElementsAs
      Seq(relocating.allocationId.getId, relocating.getTargetRelocatingShard.allocationId.getId)
    ids.distinct should have size 2

  test("a promotable (DEFAULT) replica is no search copy"):
    assignedIds(started(unassigned(false, ShardRouting.Role.DEFAULT), "n1")) shouldBe Some(Seq.empty)

  test("the copies of a shard missing from the state are unknown"):
    AspenSearchCopies.assigned(ClusterState.EMPTY_STATE, shardId) shouldBe None

  test("the copies of a shard id past the index's shard count are unknown"):
    AspenSearchCopies.assigned(state(), new ShardId(meta.getIndex, 1)) shouldBe None

  test("the copies of an index recreated under the same name (another uuid) are unknown"):
    AspenSearchCopies.assigned(state(), new ShardId("aspen", "other-uuid", 0)) shouldBe None
