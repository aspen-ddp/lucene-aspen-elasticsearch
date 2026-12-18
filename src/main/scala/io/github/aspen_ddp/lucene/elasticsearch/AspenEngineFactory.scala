package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.lucene.store.LockObtainFailedException
import org.elasticsearch.index.engine.{Engine, EngineConfig, EngineFactory}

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
  * in place: it neither sets a lock token nor takes `write.lock`, so it never fences the primary
  */
final class AspenEngineFactory extends EngineFactory:
  /** For a primary, fences other writers, then opens the engine. A lock last taken at a higher term fails
    * `LockSuperseded`; a token the directory refuses (one below its own) fails `LockObtainFailedException`. A search
    * replica's engine is opened as is
    */
  override def newReadWriteEngine(config: EngineConfig): Engine =
    if config.isPromotableToPrimary then newPrimaryEngine(config) else new AspenSearchEngine(config)

  private def newPrimaryEngine(config: EngineConfig): Engine =
    val dir = AspenTranslogProvider.aspenDirectoryOf(config.getStore)
    val term = config.getPrimaryTermSupplier.getAsLong
    try dir.setLockToken(term)
    catch
      case e: IllegalArgumentException =>
        throw new LockObtainFailedException(s"cannot set the lock token to primary term $term", e)
    config.getStore.directory().obtainLock(AspenDirectory.WriteLock).close()
    new AspenPrimaryEngine(config)
