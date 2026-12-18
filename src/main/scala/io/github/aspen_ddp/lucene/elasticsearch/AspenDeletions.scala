package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.TransportVersion
import org.elasticsearch.cluster.{AbstractNamedDiffable, ClusterState, NamedDiff}
import org.elasticsearch.cluster.metadata.{Metadata, ProjectId, ProjectMetadata}
import org.elasticsearch.common.collect.Iterators
import org.elasticsearch.common.io.stream.{StreamInput, StreamOutput}
import org.elasticsearch.common.xcontent.ChunkedToXContentHelper
import org.elasticsearch.xcontent.{ToXContent, XContentParser}

import java.util.EnumSet
import scala.jdk.CollectionConverters.*

/** A project's Aspen indices awaiting deletion of their shards' Aspen indexes, kept in cluster state by the elected
  * master (`AspenIndexCleaner`): each deleted `index.aspen.enabled` index's UUID and shard count, which index
  * tombstones do not carry. Persisted with the gateway metadata, so a full cluster restart keeps it, and returned by
  * the cluster state API (`metadata.aspen_deletions`), so operators can see pending deletions; not in snapshots. See
  * "Deleting Aspen indexes" in docs/Design.md
  *
  * @param pending index UUID to number of shards
  */
final case class AspenDeletions(pending: Map[String, Int])
    extends AbstractNamedDiffable[Metadata.ProjectCustom] with Metadata.ProjectCustom:

  override def getWriteableName: String = AspenDeletions.TYPE

  /** Every node of a cluster carrying this custom runs this plugin, built against the same Elasticsearch: the oldest
    * transport version this build talks to is the floor. A plugin cannot name a transport version of its own (they are
    * generated for server code), so a change to this custom's wire format needs a new custom type
    */
  override def getMinimalSupportedVersion: TransportVersion = TransportVersion.minimumCompatible()

  override def context(): EnumSet[Metadata.XContentContext] = Metadata.API_AND_GATEWAY

  override def writeTo(out: StreamOutput): Unit =
    out.writeVInt(pending.size)
    pending.toSeq.sorted.foreach: (uuid, shards) =>
      out.writeString(uuid)
      out.writeVInt(shards)

  override def toXContentChunked(params: ToXContent.Params): java.util.Iterator[? <: ToXContent] =
    Iterators.single[ToXContent]: (builder, _) =>
      builder.startObject(AspenDeletions.PendingField)
      pending.toSeq.sorted.foreach((uuid, shards) => builder.field(uuid, shards))
      builder.endObject()

  /** With `entries` added; an index UUID already pending keeps its entry. `this` when nothing is new */
  def adding(entries: Map[String, Int]): AspenDeletions =
    val fresh = entries.filter((uuid, _) => !pending.contains(uuid))
    if fresh.isEmpty then this else AspenDeletions(pending ++ fresh)

  /** Without `uuid`'s entry; `this` when there is none */
  def removing(uuid: String): AspenDeletions =
    if pending.contains(uuid) then AspenDeletions(pending - uuid) else this

object AspenDeletions:
  val TYPE: String = "aspen_deletions"

  private val PendingField = "pending"

  val Empty: AspenDeletions = AspenDeletions(Map.empty)

  /** `project`'s pending deletions; none when the custom is absent */
  def get(project: ProjectMetadata): AspenDeletions = project.custom[AspenDeletions](TYPE, Empty)

  /** `state` with project `projectId`'s pending deletions replaced by `deletions`, the custom removed when they are
    * none; `state` itself when they are unchanged
    */
  def put(state: ClusterState, projectId: ProjectId, deletions: AspenDeletions): ClusterState =
    val current = get(state.metadata.getProject(projectId))
    if (current eq deletions) || (current.pending.isEmpty && deletions.pending.isEmpty) then
      state
    else if deletions.pending.isEmpty then
      state.copyAndUpdateProject(projectId, _.removeCustom(TYPE))
    else
      state.copyAndUpdateProject(projectId, _.putCustom(TYPE, deletions))

  def read(in: StreamInput): AspenDeletions =
    val n = in.readVInt()
    AspenDeletions((0 until n).map(_ => in.readString() -> in.readVInt()).toMap)

  def readDiff(in: StreamInput): NamedDiff[Metadata.ProjectCustom] =
    AbstractNamedDiffable.readDiffFrom(classOf[Metadata.ProjectCustom], TYPE, in)

  /** Reads what `toXContentChunked` wrote, the parser on the custom's opening brace (as `Metadata` reads customs) or
    * before it
    */
  def fromXContent(parser: XContentParser): AspenDeletions =
    val fields = parser.map().asScala
    val entries = fields.get(PendingField) match
      case Some(m: java.util.Map[?, ?]) => m.asScala.map((k, v) => k.toString -> v.asInstanceOf[Number].intValue).toMap
      case None => Map.empty[String, Int]
      case Some(other) => throw new IllegalArgumentException(s"$TYPE.$PendingField is not an object: $other")
    AspenDeletions(entries)
