package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.AspenDirectory
import org.elasticsearch.index.shard.ShardId
import org.elasticsearch.index.store.Store

import java.util.{Collections, WeakHashMap}
import scala.jdk.CollectionConverters.*

/** The shards of this node whose primary is being handed off to a relocation target, by `Store`: once a shard's
  * store is marked, `AspenEngineFactory` gives it an `AspenSearchEngine`, so `IndexShard.resetEngine` swaps its
  * primary engine for one that never writes, closing its `IndexWriter` and releasing `write.lock` for the target.
  *
  * Identity-keyed (`Store` keeps `Object`'s equality): an engine reset reuses the shard's store, and a new copy of the
  * shard never shares it, so a mark never outlives its copy. JVM-wide and in memory only (crash-only: a crashed node's
  * shard is gone with it). The plugin clears a shard's mark as it closes (`AspenPlugin.onIndexModule`); the set holds
  * its stores weakly as well, so a mark made after that clear (a hand-off racing the close) never keeps a closed store
  * alive
  */
object AspenHandoffs:
  private val marked =
    Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap[Store, java.lang.Boolean]()))

  /** Marks `store`'s shard as handed off: engines made for it from now on are search engines */
  def mark(store: Store): Unit = marked.add(store): Unit

  def isMarked(store: Store): Boolean = marked.contains(store)

  /** Forgets `store`'s mark, if any */
  def clear(store: Store): Unit = marked.remove(store): Unit

  /** Tests: the shards of the stores marked now (one entry per store), to see a mark outlive its shard's close */
  private[elasticsearch] def markedShards: Seq[ShardId] =
    marked.synchronized(marked.asScala.toSeq.map(_.shardId))

  /** Confirms `write.lock` is released: takes it through `store`'s directory and releases it at once, as
    * `AspenEngineFactory` does. `InternalEngine.close` only logs a failed release of its writer's lock; lucene-aspen
    * lets a directory take a fence its own instance still owns after such a failure, so this releases it again. Any
    * failure to take or release the lock is thrown
    */
  def confirmReleased(store: Store): Unit =
    store.directory().obtainLock(AspenDirectory.WriteLock).close()
