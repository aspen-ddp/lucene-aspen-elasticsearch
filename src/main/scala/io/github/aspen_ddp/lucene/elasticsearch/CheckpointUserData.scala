package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.index.seqno.SequenceNumbers

/** The sequence-number state an Aspen primary adds to the user data of each NRT point it publishes, which a search
  * replica reads back from the point's `SegmentInfos`. The other keys (history and translog UUIDs) are the writer's
  * last commit's, which the publisher keeps. Every commit of an Aspen primary carries `PrimaryTermKey` too
  * (`AspenPrimaryEngine.getCommitExtraUserData`), so whichever of the two a replica shows has its term. Ported from
  * lucene-aspen-opensearch, keys unchanged
  */
object CheckpointUserData:
  /** The primary term of the primary that published the point, or made the commit */
  val PrimaryTermKey = "aspen.primary_term"

  /** The published point holds every operation up to `localCheckpoint`, the processed checkpoint captured before the
    * refresh. It may hold later ones too, so `localCheckpoint` is also given as the max sequence number: a reader
    * knows of nothing above it for certain
    */
  def encode(localCheckpoint: Long, primaryTerm: Long): java.util.Map[String, String] =
    java.util.Map.of(
      SequenceNumbers.LOCAL_CHECKPOINT_KEY, localCheckpoint.toString,
      SequenceNumbers.MAX_SEQ_NO, localCheckpoint.toString,
      PrimaryTermKey, primaryTerm.toString)

  /** @param primaryTerm `None` for user data without `PrimaryTermKey` (a commit made before this key existed) */
  final case class Decoded(localCheckpoint: Long, maxSeqNo: Long, primaryTerm: Option[Long])

  /** Reads a point's user data, or a commit's. A missing sequence number is `NO_OPS_PERFORMED`, as Elasticsearch reads
    * a commit's
    */
  def decode(userData: java.util.Map[String, String]): Decoded =
    val info = SequenceNumbers.loadSeqNoInfoFromLuceneCommit(userData.entrySet())
    Decoded(info.localCheckpoint, info.maxSeqNo, Option(userData.get(PrimaryTermKey)).map(_.toLong))
