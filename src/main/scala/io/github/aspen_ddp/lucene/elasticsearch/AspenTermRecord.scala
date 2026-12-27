package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, StopRetrying, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyAlreadyExists, KeyValueObjectPointer, ObjectRevision,
  Value}
import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, IndexNameInUse, NoSuchIndex}

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.duration.{Deadline, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, blocking}

/** What a term record holds: the highest term granted and the node it was granted to (0 and empty before the first
  * claim), and the last heartbeat with the term it was sent at (both 0 before the first). A claim leaves the heartbeat
  * as it is, so `heartbeatTerm` may be behind `term`
  */
final case class TermState(term: Long, owner: String, heartbeatTerm: Long, heartbeatMillis: Long)

/** A heartbeat at a term that is not the record's: the node is no longer the master, and nothing was written */
final class TermSuperseded(message: String) extends IOException(message)

/** A cluster's term record exists but its state index does not: damage, never a new cluster */
final class ClusterStateMissing(message: String) extends IOException(message)

/** The cluster's state index and what else is known of the cluster contradict each other, or the index is corrupt */
final class ClusterStateDamaged(message: String) extends IOException(message)

/** A cluster's term record: one Aspen key-value object, registered by name, that elects the master. Each claim is
  * granted a term nobody else ever gets, which is what makes it safe for nodes to forget their votes. See "Cluster
  * state in Aspen" in docs/Design.md
  *
  * Every write requires the object revision it read, and moves it. So of all writes based on one revision at most one
  * commits, terms only rise, and a claim and a heartbeat cannot overwrite each other.
  *
  * Reads are settled (`AspenClient.settledReaderBy`): they reflect every write committed before they began. Every call
  * takes at most the node's `ioTimeout`, or its own `limit` if that is shorter, and then fails, as every other failure
  * does, with an `IOException` naming the cluster. It starts no further attempt then, but a write it had already sent
  * may still commit: at worst a term is lost, granted to nobody
  *
  * @param node the node whose client and options it uses
  */
final class AspenTermRecord private (val node: AspenNode, clusterName: String,
                                     private[elasticsearch] val pointer: KeyValueObjectPointer):
  import AspenTermRecord.*

  private given ExecutionContext = node.executionContext

  /** The name of the lucene-aspen index that holds the cluster's state */
  val stateIndexName: String = AspenTermRecord.stateIndexName(clusterName)

  /** The failure of whoever finds the state index gone: this record exists, so it is damage */
  private[elasticsearch] def stateIndexMissing: ClusterStateMissing = AspenTermRecord.stateIndexMissing(clusterName)

  def read(limit: FiniteDuration = node.options.ioTimeout): Future[TermState] =
    bounded(node, clusterName, "Reading the term record", limit): deadline =>
      load(deadline).map(decode)

  /** Claims a term for the node `owner` and returns the term granted: `proposed`, or the one after the record's if that
    * is higher.
    *
    * An attempt of unknown outcome is settled by the read the next attempt starts with. The owner read proves nothing,
    * as the same node may have made another claim. The revision of the term's key does: it is the id of the transaction
    * that wrote it. If that is one of this call's attempts, it committed and its term is this call's alone. If not, no
    * term of this call is in the record, and it is safe to claim again even while an attempt may still commit: if the
    * object has moved on, the attempt's required revision is gone for good, and if it has not, the new attempt requires
    * the same revision, so only one of the two can commit. Should the old one win, the new one aborts and the next read
    * finds it. An attempt that committed and was superseded before that read has lost its term. A claim not settled in
    * time fails
    */
  def claim(proposed: Long, owner: String, limit: FiniteDuration = node.options.ioTimeout): Future[Long] =
    bounded(node, clusterName, "Claiming a term", limit): deadline =>
      // The term each attempt of this call would be granted, by the revision it would write. Attempts run one at a time
      @volatile var attempts = Map.empty[ObjectRevision, Long]
      retrying(node, deadline):
        load(deadline).flatMap: state =>
          attempts.get(state.contents(TermKey).revision) match
            case Some(granted) => Future.successful(granted)
            case None =>
              // Fails rather than wrap around after the highest term
              val term = math.max(proposed, Math.addExact(decode(state).term, 1L))
              node.client.transact: tx =>
                attempts += tx.revision -> term
                write(tx, state, Insert(TermKey, encodeTerm(term, owner)))
                Future.successful(term)

  /** Records a heartbeat of the master of `term`, sent at `millis`. Fails `TermSuperseded`, writing nothing, if the
    * record's term is another. An attempt of unknown outcome is simply repeated: writing a heartbeat twice is harmless,
    * and neither attempt can commit once a claim has
    */
  def heartbeat(term: Long, millis: Long, limit: FiniteDuration = node.options.ioTimeout): Future[Unit] =
    bounded(node, clusterName, "Writing a heartbeat", limit): deadline =>
      retrying(node, deadline):
        load(deadline).flatMap: state =>
          val current = decode(state)
          if current.term != term then
            Future.failed(StopRetrying(new TermSuperseded(s"The heartbeat of cluster $clusterName at term $term is " +
              s"refused: its term is ${current.term}, claimed by node ${current.owner}")))
          else
            node.client.transact: tx =>
              write(tx, state, Insert(HeartbeatKey, encodeHeartbeat(term, millis)))
              Future.unit

  private def load(deadline: Deadline): Future[KeyValueObjectState] =
    node.client.settledReaderBy(deadline).read(pointer)

  /** Stages `insert`, requiring the revision of `read`, which also pins the transaction */
  private def write(tx: Transaction, read: KeyValueObjectState, insert: Insert): Unit =
    tx.update(pointer, Some(read.revision), None, Nil, List(insert))

object AspenTermRecord:
  /** The Aspen registry namespace of this plugin's own objects */
  val RegistryNamespace = "lucene-aspen-elasticsearch"

  /** The name of the state index of the cluster `clusterName`, and of its term record in `RegistryNamespace` */
  def stateIndexName(clusterName: String): String = s"elasticsearch-cluster/$clusterName"

  /** Opens the term record of the cluster `clusterName`, creating what is missing: the state index first, then the
    * record, so a crash between the two leaves an index without a record, which the next call completes. A record
    * without its index is therefore damage: `ClusterStateMissing`, and nothing is created. So is an index with files
    * but no record (`ClusterStateDamaged`), since only a master writes them, at a term of the record: a new record
    * would grant that cluster's terms again.
    *
    * Something is created only once the registry has proved it absent, never because a read failed. Any number of nodes
    * may call this at once: names are registered once, so all end with the same index and record. The loser of a race,
    * and a create of unknown outcome, look the name up again
    */
  def openOrCreate(node: AspenNode, clusterName: String): Future[AspenTermRecord] =
    given ExecutionContext = node.executionContext
    val client = node.client
    val name = stateIndexName(clusterName)

    def openIndex(): Future[AspenIndex] = AspenIndex.open(client, name, node.options)

    /** The id the record is registered under. The registry confirms an absence with a settled read */
    def registeredId(): Future[Option[UUID]] =
      client.getRegisteredId(RegistryNamespace, name).map(Some(_)).recover:
        case _: NoSuchElementException => None

    def openRecord(id: UUID): Future[AspenTermRecord] =
      for
        pointer <- client.getRegisteredKeyValueObject(id)
        _ <- openIndex().recoverWith:
          case _: NoSuchIndex =>
            Future.failed(stateIndexMissing(clusterName))
      yield new AspenTermRecord(node, clusterName, pointer)

    def ensureIndex(deadline: Deadline): Future[AspenIndex] =
      openIndex().recoverWith:
        case _: NoSuchIndex =>
          requireTime(deadline)
          AspenIndex.create(client, name, node.config, node.options).recoverWith:
            case _: IndexNameInUse => openIndex()
            // Not registered when it looked. Another create is safe, as only one can register the name
            case e: IOException if e.getCause.isInstanceOf[TransactionOutcomeUnknown] => Future.failed(e.getCause)

    /** Fails if `index` has files. If they are those of a master whose record was created since it was looked for, the
      * record is there now
      */
    def requireUnused(index: AspenIndex): Future[Unit] =
      val files = Future(blocking:
        // Settled, as a file missed would pass for an unused index
        val directory = AspenDirectory.open(index, node.options.copy(mirror = None, settledReads = true))
        try directory.listAll().toSeq finally directory.close())(using AspenDirectoryFactory.openers)
      files.flatMap: files =>
        if files.isEmpty then
          Future.unit
        else
          registeredId().map: id =>
            if id.isEmpty then
              throw new ClusterStateDamaged(s"The state of cluster $clusterName is damaged: its state index $name " +
                "is in use but its term record does not exist in Aspen. Nothing was created")

    def createRecord(deadline: Deadline): Future[AspenTermRecord] =
      client.getAllocator(node.config.metadataAllocator).flatMap: allocator =>
        requireTime(deadline)
        client.transact: tx =>
          given Transaction = tx
          val id = UUID.randomUUID()
          for
            // First, so a taken name fails before anything is allocated. The registry insert pins the transaction
            _ <- client.prepareRegisterId(RegistryNamespace, name, id)
            pointer <- allocator.allocateKeyValueObject(Map(
              TermKey -> Value(encodeTerm(0L, "")), HeartbeatKey -> Value(encodeHeartbeat(0L, 0L))))
            _ <- client.prepareRegisterObject(id, pointer)
          yield new AspenTermRecord(node, clusterName, pointer)

    def attempt(deadline: Deadline): Future[AspenTermRecord] =
      registeredId().flatMap:
        case Some(id) => openRecord(id)
        case None =>
          ensureIndex(deadline).flatMap(requireUnused).flatMap(_ => createRecord(deadline)).recoverWith:
            case _: KeyAlreadyExists => attempt(deadline)

    bounded(node, clusterName, "Opening the term record", node.options.ioTimeout): deadline =>
      retrying(node, deadline)(attempt(deadline))

  private def stateIndexMissing(clusterName: String): ClusterStateMissing =
    new ClusterStateMissing(s"The state of cluster $clusterName is damaged: its term record exists in Aspen but its " +
      s"state index ${stateIndexName(clusterName)} does not. Nothing was created")

  // ---- Encoding: two keys, each value a format byte and its fields, big-endian ----

  private val Format: Byte = 1
  private val TermKey = Key("term")
  private val HeartbeatKey = Key("heartbeat")

  private def encodeTerm(term: Long, owner: String): Array[Byte] =
    val name = owner.getBytes(UTF_8)
    ByteBuffer.allocate(1 + 8 + name.length).put(Format).putLong(term).put(name).array

  private def encodeHeartbeat(term: Long, millis: Long): Array[Byte] =
    ByteBuffer.allocate(1 + 8 + 8).put(Format).putLong(term).putLong(millis).array

  private def decode(state: KeyValueObjectState): TermState =
    def fields(key: Key): ByteBuffer =
      val buffer = ByteBuffer.wrap(state.contents(key).value.bytes)
      val format = buffer.get()
      if format != Format then
        throw new IOException(s"the term record is of format $format, and this node reads format $Format only")
      buffer
    val term = fields(TermKey)
    val heartbeat = fields(HeartbeatKey)
    TermState(term.getLong(), UTF_8.decode(term).toString, heartbeat.getLong(), heartbeat.getLong())

  // ---- Limits and failures ----

  /** Runs `f` with a deadline `limit`, at most `ioTimeout`, from now, failing at the deadline if it has not completed:
    * `f` may then still be waiting for Aspen, and its outcome is dropped. Every failure is an `IOException` naming the
    * cluster
    */
  private def bounded[T](node: AspenNode, clusterName: String, what: String, limit: FiniteDuration)
                        (f: Deadline => Future[T])(using ExecutionContext): Future[T] =
    val bound = limit.min(node.options.ioTimeout)
    val deadline = bound.fromNow
    val timeout = node.client.after(bound).flatMap(_ => Future.failed(new IOException(s"timed out after $bound")))
    Future.firstCompletedOf(List(Future.unit.flatMap(_ => f(deadline)), timeout)).recoverWith:
      case e: (TermSuperseded | ClusterStateMissing | ClusterStateDamaged) => Future.failed(e)
      case e => Future.failed(new IOException(s"$what of cluster $clusterName failed: $e", e))

  /** Retries an attempt that collided or whose outcome is unknown, with the client's backoff, until `deadline`: it must
    * recognise what an earlier one may have committed. Any other failure ends it
    */
  private def retrying[T](node: AspenNode, deadline: Deadline)(attempt: => Future[T]): Future[T] =
    var first = true
    node.client.retryStrategy.retryUntilSuccessful((e: Throwable) => StopRetrying.unlessCollision(e)):
      if !first then
        requireTime(deadline)
      first = false
      attempt

  /** Stops a call that has already failed at its deadline from writing any more */
  private def requireTime(deadline: Deadline): Unit =
    if deadline.isOverdue() then
      throw StopRetrying(new IOException("timed out"))
