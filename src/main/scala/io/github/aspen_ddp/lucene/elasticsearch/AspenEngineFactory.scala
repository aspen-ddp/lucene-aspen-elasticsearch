package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.{AspenDirectory, Prewarm}
import io.github.aspen_ddp.lucene.elasticsearch.AspenPrimaryEngine.PublishedPoint
import org.apache.lucene.store.LockObtainFailedException
import org.elasticsearch.index.engine.{Engine, EngineConfig, EngineFactory}
import org.elasticsearch.index.shard.ShardId

import scala.concurrent.Future
import scala.concurrent.duration.Duration

/** The engine factory of a shard whose store is in Aspen: an `AspenPrimaryEngine` (Elasticsearch's `InternalEngine`,
  * publishing each refresh to Aspen), once other writers are fenced. The directory's lock token is set to the config's
  * primary term, and `write.lock` is taken and released: a writer at a lower term loses the lock at once and its next
  * append or commit fails, and a crashed writer at the same term is waited out (the directory's `lockWait`). This has
  * to happen before `InternalEngine`'s constructor, which reads the last commit and opens the translog before its
  * `IndexWriter` takes `write.lock`: a live old writer could otherwise commit and trim the translog after that read,
  * and the new engine would start from a stale commit with the operations between it and the trim missing. The lock
  * is taken through the store's directory, so its wrappers see it. See "Pieces" in
  * docs/superpowers/specs/2026-12-18-translog-design.md
  *
  * A search replica's config (not promotable to primary) gets an `AspenSearchEngine`, which reads the primary's index
  * in place: it neither sets a lock token nor takes `write.lock`, so it never fences the primary. So does a primary
  * being handed off to a relocation target (its store marked in `AspenHandoffs`): `IndexShard.resetEngine` swaps its
  * primary engine for that search engine, whose writer-mode directory it never writes through
  *
  * Each primary engine announces the points it publishes, while its shard has a search copy, through its own
  * `AspenAnnouncer` over `send` for its shard: one announcement in flight per engine, the newest waiting.
  *
  * @param warm how primary engines warm new segments (`Prewarm.warm`; tests record the calls)
  * @param searchCopies the allocation ids of a shard's assigned search copies (`AspenSearchCopies.assigned`), `None` if
  *   the shard is missing from the cluster state. Its primary engine reads them at each scheduled refresh, where it may
  *   go search-idle only once each has consented to being held back, and at each publish, which is announced unless
  *   there are none. By default every shard is missing, so never idles and announces
  * @param send starts sending a shard's announcement (primary term, version) to its search replicas, and calls the
  *   function it is given once the send ends; see `AspenAnnouncer`. By default nothing is sent
  * @param flushPrimary how a search engine has its shard's primary flush (`AspenSearchEngine.acquireLastIndexCommit`).
  *   By default it fails
  * @param wakePrimary how a held search engine wakes its shard's primary before it polls
  *   (`AspenSearchEngine.maybeRefresh`). By default it fails
  * @param ask starts asking a shard's search copy to be held back, and calls the function it is given with the answer;
  *   see `AspenHoldBack`, of which each primary engine has its own. By default every copy refuses, so a primary with a
  *   search copy never idles
  */
final class AspenEngineFactory(warm: AspenPrimaryEngine.Warm = Prewarm.warm,
                               searchCopies: ShardId => Option[Set[String]] = _ => None,
                               send: AspenEngineFactory.Send = AspenEngineFactory.NoSend,
                               flushPrimary: AspenEngineFactory.FlushPrimary = AspenEngineFactory.NoFlushPrimary,
                               ask: AspenEngineFactory.Ask = AspenEngineFactory.NoAsk,
                               wakePrimary: AspenEngineFactory.WakePrimary = AspenEngineFactory.NoWakePrimary)
    extends EngineFactory:
  /** For a primary, fences other writers, then opens the engine. A lock last taken at a higher term fails
    * `LockSuperseded`; a token the directory refuses (one below its own) fails `LockObtainFailedException`. A search
    * replica's engine, or a handed-off primary's, is opened as is
    */
  override def newReadWriteEngine(config: EngineConfig): Engine =
    if AspenHandoffs.isMarked(config.getStore) || !config.isPromotableToPrimary then
      new AspenSearchEngine(config, flushPrimary, wakePrimary)
    else
      newPrimaryEngine(config)

  private def newPrimaryEngine(config: EngineConfig): Engine =
    val dir = AspenTranslogProvider.aspenDirectoryOf(config.getStore)
    val term = config.getPrimaryTermSupplier.getAsLong
    try dir.setLockToken(term)
    catch
      case e: IllegalArgumentException =>
        throw new LockObtainFailedException(s"cannot set the lock token to primary term $term", e)
    config.getStore.directory().obtainLock(AspenDirectory.WriteLock).close()
    val shardId = config.getShardId
    val announcer = AspenAnnouncer(send(shardId, _, _, _))
    val holdBack = AspenHoldBack(ask(shardId, _, _))
    new AspenPrimaryEngine(config, holdBack, warm, () => searchCopies(shardId), announcer.announce)

object AspenEngineFactory:
  /** Starts sending a shard's announcement (primary term, version), calling the function given once the send ends */
  type Send = (ShardId, Long, Long, () => Unit) => Unit

  /** Sends nothing: the send ends at once */
  val NoSend: Send = (_, _, _, done) => done()

  /** Flushes a shard's primary, wherever it is; the generation of the primary's last commit after the flush, which
    * holds every operation the primary had completed when it was asked
    */
  type FlushPrimary = ShardId => Future[Long]

  /** Fails: there is no way to reach the primary */
  val NoFlushPrimary: FlushPrimary = shardId =>
    Future.failed(new IllegalStateException(s"$shardId has no way to flush its primary"))

  /** Wakes a shard's primary, wherever it is, for the held search copy with the allocation id given
    * (`AspenPrimaryEngine.wake`); the primary's newest published point. Never waits, and always completes in the end (a
    * timeout is a failure): the copy starts no other wake meanwhile
    */
  type WakePrimary = (ShardId, String) => Future[PublishedPoint]

  /** Fails: there is no way to reach the primary */
  val NoWakePrimary: WakePrimary = (shardId, _) =>
    Future.failed(new IllegalStateException(s"$shardId has no way to wake its primary"))

  /** Starts asking a shard's search copy, by its allocation id, to be held back while its primary skips scheduled
    * refreshes, calling the function given with the copy's answer. Never waits; a failure or timeout is
    * `Refuse(Duration.Zero)`
    */
  type Ask = (ShardId, String, HoldBackAnswer => Unit) => Unit

  /** Asks nobody: every copy refuses at once */
  val NoAsk: Ask = (_, _, answer) => answer(HoldBackAnswer.Refuse(Duration.Zero))
