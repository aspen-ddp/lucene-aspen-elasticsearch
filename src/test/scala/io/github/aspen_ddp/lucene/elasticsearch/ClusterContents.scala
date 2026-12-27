package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.action.DocWriteResponse
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.support.WriteRequest
import org.elasticsearch.cluster.ClusterState
import org.elasticsearch.cluster.metadata.{IndexMetadata, Metadata, ProjectId}
import org.elasticsearch.common.xcontent.{ChunkedToXContent, XContentHelper}
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.xcontent.{ToXContent, XContentFactory, XContentType}
import org.scalatest.Assertion
import org.scalatest.matchers.should.Matchers.*

import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/** Every document that a cluster acknowledged, as it acknowledged it, to be compared with what it holds later, when all
  * its nodes were replaced. Used by one thread
  */
final class AckedDocs:
  import AckedDocs.*

  /** By concrete index and ID; `None` for a deleted document */
  private val docs = mutable.Map[(String, String), Option[Doc]]()

  /** The highest sequence number acknowledged, by concrete index and shard */
  private val highest = mutable.Map[(String, Int), Long]()

  private def timeout = TestCluster.timeValue(TestCluster.Timeout)

  private def client(cluster: TestCluster) = cluster.client(cluster.running.head)

  private def ack(response: DocWriteResponse, doc: Option[Doc]): Unit =
    docs((response.getIndex, response.getId)) = doc
    val shard = (response.getIndex, response.getShardId.id)
    highest(shard) = highest.getOrElse(shard, -1L).max(response.getSeqNo)

  private def written(response: DocWriteResponse, source: String): Doc =
    Doc(parse(source), response.getVersion, response.getSeqNo, response.getPrimaryTerm)

  /** Creates or replaces a document, through the last node, with no refresh. A null `id` is chosen by Elasticsearch, as
    * a data stream needs
    */
  def index(cluster: TestCluster, target: String, id: String, source: String): Unit =
    val request = new IndexRequest(target).id(id).create(id == null).source(source, XContentType.JSON)
    val response = cluster.client(cluster.running.last).index(request).actionGet(timeout)
    ack(response, Some(written(response, source)))

  /** Indexes a document that the data stream `stream` cannot map, and keeps what its failure store made of it */
  def fail(cluster: TestCluster, stream: String, source: String): Unit =
    val response = client(cluster).index(new IndexRequest(stream).create(true).source(source, XContentType.JSON))
      .actionGet(timeout)
    response.getIndex should startWith(".fs-")
    val stored = client(cluster).prepareGet(response.getIndex, response.getId).get(timeout)
    ack(response, Some(Doc(stored.getSourceAsMap, response.getVersion, response.getSeqNo, response.getPrimaryTerm)))

  /** Updates a document by a script-less partial update, giving it `whole` as its source */
  def update(cluster: TestCluster, index: String, id: String, part: String, whole: String): Unit =
    val response = client(cluster).prepareUpdate(index, id).setDoc(part, XContentType.JSON).get(timeout)
    ack(response, Some(written(response, whole)))

  def delete(cluster: TestCluster, index: String, id: String): Unit =
    val response = client(cluster).prepareDelete(index, id).get(timeout)
    response.getResult shouldBe DocWriteResponse.Result.DELETED
    ack(response, None)

  def indices: Set[String] = docs.keySet.map(_._1).toSet

  /** Every document is found by its ID and by a search of its index, with the content, version, sequence number and
    * term acknowledged, and the indices hold no others
    */
  def assertHeldBy(cluster: TestCluster): Assertion =
    docs.exists(_._2.isEmpty) shouldBe true
    for ((index, id), doc) <- docs do
      withClue(s"$index/$id: "):
        val got = client(cluster).prepareGet(index, id).get(timeout)
        val held = Option.when(got.isExists)(
          Doc(got.getSourceAsMap, got.getVersion, got.getSeqNo, got.getPrimaryTerm))
        held shouldBe doc
    client(cluster).admin().indices().prepareRefresh(indices.toSeq*).get(timeout)
    for index <- indices do
      withClue(s"$index: "):
        val response = client(cluster).prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(1000)
          .setVersion(true).seqNoAndPrimaryTerm(true).get(timeout)
        try
          response.getFailedShards shouldBe 0
          val found = response.getHits.getHits.map(h =>
            h.getId -> Doc(h.getSourceAsMap, h.getVersion, h.getSeqNo, h.getPrimaryTerm)).toMap
          found shouldBe docs.collect { case ((`index`, id), Some(doc)) => id -> doc }.toMap
        finally response.decRef()
    succeed

  /** Writes to one document that is there and one that was deleted, if any, in each index. Their versions and sequence
    * numbers go on from those acknowledged
    */
  def assertGoesOn(cluster: TestCluster): Assertion =
    for index <- indices do
      withClue(s"$index: "):
        for deleted <- List(true, false) do
          docs.find((key, doc) => key._1 == index && doc.isEmpty == deleted).foreach: (key, doc) =>
            val source = """{"@timestamp": "2026-01-02T00:00:00Z", "n": 1000}"""
            val request = new IndexRequest(index).id(key._2).source(source, XContentType.JSON)
            // Only if the document is still the one acknowledged. A data stream's index takes no other write
            doc.foreach(d => request.setIfSeqNo(d.seqNo).setIfPrimaryTerm(d.term))
            val before = highest.toMap
            val response = client(cluster).index(request).actionGet(timeout)
            response.getSeqNo should be > before((index, response.getShardId.id))
            doc.foreach: d =>
              response.getVersion shouldBe d.version + 1
              response.getPrimaryTerm should be > d.term
            ack(response, Some(written(response, source)))
    succeed

object AckedDocs:
  private final case class Doc(source: java.util.Map[String, AnyRef], version: Long, seqNo: Long, term: Long)

  private def parse(json: String): java.util.Map[String, AnyRef] =
    XContentHelper.convertToMap(XContentType.JSON.xContent, json, false)

/** A cluster's metadata as it is stored, each value by its path: what is between Elasticsearch's own field names, so
  * what is added to it later is compared too
  */
object MetadataContents:
  private val Stored = new ToXContent.MapParams(java.util.Map.of(Metadata.CONTEXT_MODE_PARAM,
    Metadata.CONTEXT_MODE_GATEWAY, "flat_settings", "true", "binary", "false"))

  def apply(state: ClusterState): Map[String, String] =
    val project = state.metadata.getProject(ProjectId.DEFAULT)
    // Metadata writes everything but the indices in this form
    val rest = flat("", json(ChunkedToXContent.wrapAsToXContent(state.metadata)))
    val indices = project.indices.values.asScala.toSeq.map: index =>
      flat(s"index/${index.getIndex.getName}", json((builder, params) =>
        IndexMetadata.Builder.toXContent(index, builder, params)
        builder))
    indices.foldLeft(rest)(_ ++ _)

  /** The paths whose value differs, or is on one side only */
  def differences(before: Map[String, String], after: Map[String, String]): Set[String] =
    (before.keySet ++ after.keySet).filter(path => before.get(path) != after.get(path))

  private def json(content: ToXContent): java.util.Map[String, AnyRef] =
    val builder = XContentFactory.jsonBuilder()
    builder.startObject()
    content.toXContent(builder, Stored)
    builder.endObject()
    XContentHelper.convertToMap(org.elasticsearch.common.bytes.BytesReference.bytes(builder), false, XContentType.JSON)
      .v2

  private def flat(path: String, value: Any): Map[String, String] = value match
    case m: java.util.Map[?, ?] if !m.isEmpty =>
      m.asScala.toSeq.flatMap((k, v) => flat(s"$path/$k", v)).toMap
    case l: java.util.List[?] if !l.isEmpty =>
      l.asScala.toSeq.zipWithIndex.flatMap((v, i) => flat(s"$path/$i", v)).toMap
    case other => Map(path -> String.valueOf(other))
