package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.lucene.store.Lock
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.engine.EngineConfig
import org.elasticsearch.index.seqno.SequenceNumbers
import org.elasticsearch.index.translog.TranslogDeletionPolicy

import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*

/** A shard's Aspen translog driven directly, as Elasticsearch's `TranslogTests` drive `Translog`: a new history made by
  * `bootstrap`, translogs opened on it by `open`, the suppliers they read, the deletion policy they share, and the
  * sequence numbers reported persisted. `open` holds the directory's `write.lock`, as the engine's `IndexWriter` does
  * while its translog writes; `release` gives it up, as a crashed or closed engine's would
  */
final class TranslogFixture(val dir: AspenDirectory, val provider: AspenTranslogProvider = AspenTranslogProvider(),
                            settings: Settings = Settings.EMPTY) extends AutoCloseable:
  val shard: ShardFixture = ShardFixture(dir, settings)

  val globalCheckpoint: AtomicLong = AtomicLong(SequenceNumbers.NO_OPS_PERFORMED)
  val primaryTerm: AtomicLong = AtomicLong(1L)
  val deletionPolicy: TranslogDeletionPolicy = new TranslogDeletionPolicy()

  /** Each call of the persisted-sequence-number consumer, its sequence numbers copied */
  val persistedCalls: CopyOnWriteArrayList[Seq[Long]] = new CopyOnWriteArrayList()

  val config: EngineConfig = shard.engineConfig(() => globalCheckpoint.get, () => primaryTerm.get, provider)

  private var uuid: String = null
  private var lock: Lock = null

  /** The translog UUID of the history `bootstrap` made */
  def translogUUID: String = uuid

  /** Every sequence number reported persisted, in the order reported */
  def persisted: Seq[Long] = persistedCalls.asScala.toSeq.flatten

  /** Opens translogs on the history `translogUUID`, made by another fixture over the same Aspen index */
  def adopt(translogUUID: String): Unit = uuid = translogUUID

  /** A new history at the current global checkpoint and term */
  def bootstrap(): String =
    uuid = provider.createEmptyTranslog(shard.context, globalCheckpoint.get, primaryTerm.get, null)
    uuid

  /** A translog on the history, by `through` (the fixture's provider by default), under `write.lock` */
  def open(through: AspenTranslogProvider = provider): AspenTranslog =
    if lock == null then lock = dir.obtainLock(AspenDirectory.WriteLock)
    through.openTranslog(config, uuid, deletionPolicy, () => globalCheckpoint.get, () => primaryTerm.get,
      refs => persistedCalls.add((refs.offset until refs.offset + refs.length).map(refs.longs(_))))
      .asInstanceOf[AspenTranslog]

  /** Gives up `write.lock`, if held */
  def release(): Unit =
    if lock != null then
      lock.close()
      lock = null

  override def close(): Unit =
    try release()
    finally shard.close()
