package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.cluster.metadata.{Metadata, ProjectId, ProjectMetadata}
import org.elasticsearch.cluster.{ClusterName, ClusterState, NamedDiff}
import org.elasticsearch.common.io.stream.{BytesStreamOutput, NamedWriteableAwareStreamInput, NamedWriteableRegistry}
import org.elasticsearch.common.xcontent.ChunkedToXContent
import org.elasticsearch.xcontent.json.JsonXContent
import org.elasticsearch.xcontent.{NamedXContentRegistry, ToXContent, XContentParserConfiguration}
import org.scalatest.funsuite.AnyFunSuite

import java.util.EnumSet

class AspenDeletionsSuite extends AnyFunSuite:
  EsLogging.ensure()

  private val plugin = new AspenPlugin
  private val writeables = new NamedWriteableRegistry(plugin.getNamedWriteables)
  private val xContent = new NamedXContentRegistry(plugin.getNamedXContent)

  private val two = AspenDeletions(Map("uuid-a" -> 3, "uuid-b" -> 1))

  /** Writes `custom` as a named writeable and reads it back through the plugin's registry, as cluster state does */
  private def streamed(custom: Metadata.ProjectCustom): Metadata.ProjectCustom =
    val out = new BytesStreamOutput()
    out.writeNamedWriteable(custom)
    val in = new NamedWriteableAwareStreamInput(out.bytes.streamInput, writeables)
    in.readNamedWriteable(classOf[Metadata.ProjectCustom])

  test("an AspenDeletions survives a stream round trip, empty or not"):
    assert(streamed(two) == two)
    assert(streamed(AspenDeletions.Empty) == AspenDeletions.Empty)

  test("an AspenDeletions survives an x-content round trip through the plugin's registry"):
    val builder = JsonXContent.contentBuilder()
    builder.startObject()
    ChunkedToXContent.wrapAsToXContent(two).toXContent(builder, ToXContent.EMPTY_PARAMS)
    builder.endObject()
    val parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY.withRegistry(xContent),
      org.elasticsearch.common.Strings.toString(builder))
    // As ProjectMetadata reads a custom: positioned on the object's start
    parser.nextToken()
    assert(parser.namedObject(classOf[Metadata.ProjectCustom], AspenDeletions.TYPE, null) == two)

  test("a diff between two AspenDeletions streams and applies"):
    val after = AspenDeletions(Map("uuid-b" -> 1, "uuid-c" -> 5))
    val out = new BytesStreamOutput()
    out.writeNamedWriteable(after.diff(two).asInstanceOf[NamedDiff[Metadata.ProjectCustom]])
    val in = new NamedWriteableAwareStreamInput(out.bytes.streamInput, writeables)
    val diff = in.readNamedWriteable(classOf[NamedDiff[?]]).asInstanceOf[NamedDiff[Metadata.ProjectCustom]]
    assert(diff.getWriteableName == AspenDeletions.TYPE)
    assert(diff.apply(two) == after)

  test("it is persisted with the gateway metadata and returned by the cluster state API, and empty when absent"):
    assert(two.context() == EnumSet.of(Metadata.XContentContext.GATEWAY, Metadata.XContentContext.API))
    val empty = ClusterState.builder(ClusterName.DEFAULT)
      .metadata(Metadata.builder().put(ProjectMetadata.builder(ProjectId.DEFAULT))).build()
    assert(AspenDeletions.get(empty.metadata.getProject(ProjectId.DEFAULT)).pending.isEmpty)
    val withIt = AspenDeletions.put(empty, ProjectId.DEFAULT, two)
    assert(AspenDeletions.get(withIt.metadata.getProject(ProjectId.DEFAULT)) == two)
    assert(AspenDeletions.put(withIt, ProjectId.DEFAULT, AspenDeletions.get(withIt.metadata.getProject(ProjectId.DEFAULT)))
      eq withIt)

  test("removing the last entry removes the custom from the project, rather than leaving an empty one"):
    val empty = ClusterState.builder(ClusterName.DEFAULT)
      .metadata(Metadata.builder().put(ProjectMetadata.builder(ProjectId.DEFAULT))).build()
    val one = AspenDeletions.put(empty, ProjectId.DEFAULT, AspenDeletions(Map("uuid-a" -> 1)))
    val none = AspenDeletions.put(one, ProjectId.DEFAULT, AspenDeletions.get(one.metadata.getProject(ProjectId.DEFAULT))
      .removing("uuid-a"))
    assert(none.metadata.getProject(ProjectId.DEFAULT).custom[AspenDeletions](AspenDeletions.TYPE) == null)
    assert(AspenDeletions.put(empty, ProjectId.DEFAULT, AspenDeletions.Empty) eq empty)

  test("adding and removing are idempotent"):
    assert(two.adding(Map("uuid-a" -> 3)) eq two)
    assert(two.removing("uuid-z") eq two)
    assert(two.adding(Map("uuid-c" -> 2)).pending == two.pending + ("uuid-c" -> 2))
    assert(two.removing("uuid-a").pending == Map("uuid-b" -> 1))
