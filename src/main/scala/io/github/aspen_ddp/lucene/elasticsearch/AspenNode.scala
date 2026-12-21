package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.lucene.{BlockCache, DirectoryOptions, IndexConfig, MirrorOptions, PrewarmOptions}
import org.elasticsearch.index.shard.ShardPath

import scala.concurrent.ExecutionContext
import scala.util.Try

/** What a node's Aspen shards share: the node's `AspenClient`, the configuration of the shard indexes it creates, and
  * the options of their directories. Crash-only: nothing depends on `close`, which only releases the client early
  *
  * @param release closes the client and what it runs on, best-effort; run once by `close`
  * @param mirror  on a hot node, the local mirror of the shard at a shard path (`AspenMirrors.mirrorOptions`); `None`
  *                on a warm node, whose shards are remote
  */
final class AspenNode(val client: AspenClient, val config: IndexConfig, val options: DirectoryOptions,
                      release: () => Unit = () => (), val mirror: Option[ShardPath => MirrorOptions] = None)
                     (using val executionContext: ExecutionContext):
  private val released = java.util.concurrent.atomic.AtomicBoolean(false)

  /** Releases the client, best-effort; later calls do nothing */
  def close(): Unit =
    if released.compareAndSet(false, true) then
      Try(release())

object AspenNode:
  /** lucene-aspen's default directory options, with leases naming the node, and `write.lock` waited for until a crashed
    * holder's lease could have expired (`leaseExpiry` plus one renewal interval). Only takeovers at an equal primary
    * term wait (the lock token is the primary term, and a higher term takes the lock at once): none occurs while Aspen
    * shards are never moved; with copy-free relocation (stage 3), an aborted hand-off whose target died holding the
    * lock. Reads go through `blockCache` (the node's, or `BlockCache.shared`) and new readers are warmed within
    * `prewarm` (`AspenNodeSettings.prewarmOptions`)
    */
  def directoryOptions(nodeId: String, blockCache: BlockCache = BlockCache.shared,
                       prewarm: PrewarmOptions = PrewarmOptions()): DirectoryOptions =
    val defaults = DirectoryOptions()
    defaults.copy(holder = nodeId, lockWait = defaults.leaseExpiry + defaults.leaseRenewInterval,
      blockCache = blockCache, prewarm = prewarm)
