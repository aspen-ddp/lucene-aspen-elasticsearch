package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.lucene.store.Directory
import org.elasticsearch.action.ActionListener
import org.elasticsearch.cluster.metadata.IndexMetadata
import org.elasticsearch.cluster.routing.{RecoveryPriority, RecoverySource, ShardRouting, UnassignedInfo}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.index.{IndexSettings, IndexVersion}
import org.elasticsearch.index.shard.ShardId
import org.elasticsearch.threadpool.{TestThreadPool, ThreadPool}
import org.scalatest.funsuite.AnyFunSuite

import java.util.UUID
import java.util.concurrent.{CompletableFuture, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Promise
import scala.concurrent.duration.*

/** Which recovering copies `AspenServeFirstWait` holds back on a hot node with serve-first off: peer recovery targets
  * (a new replica, a relocation target) of an open Aspen index; never a primary's recovery from its store or a
  * promotion (which is no recovery at all). And how a wait ends: local, the floor, the time limit, the shard gone,
  * the shard abandoned while its open is pending, without holding a thread between its steps
  */
class AspenServeFirstWaitSuite extends AnyFunSuite:
  EsLogging.ensure()

  private def indexSettings(aspen: Boolean = true, closed: Boolean = false): IndexSettings =
    val md = IndexMetadata.builder("i")
      .state(if closed then IndexMetadata.State.CLOSE else IndexMetadata.State.OPEN)
      .settings(Settings.builder()
        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
        .put(IndexMetadata.SETTING_INDEX_UUID, UUID.randomUUID().toString)
        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
        .put(AspenStoreSettings.Enabled.getKey, aspen))
      .build()
    new IndexSettings(md, Settings.EMPTY)

  private val open = indexSettings()
  private val shardId = new ShardId(open.getIndex, 0)
  private val unassigned = new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test")

  private def initializing(primary: Boolean, source: RecoverySource,
                           role: Option[ShardRouting.Role] = None): ShardRouting =
    ShardRouting.newUnassigned(shardId, primary, source, unassigned,
      role.getOrElse(if primary then ShardRouting.Role.DEFAULT else ShardRouting.Role.SEARCH_ONLY),
      RecoveryPriority.UNASSIGNED_EXPECTED).initialize("node-a", null, ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE)

  private val newReplica = initializing(false, RecoverySource.PeerRecoverySource.INSTANCE)
  private val startedPrimary =
    initializing(true, RecoverySource.EmptyStoreRecoverySource.INSTANCE).moveToStarted(0L)
  private val startedReplica = newReplica.moveToStarted(0L)

  private def relocationTarget(r: ShardRouting): ShardRouting =
    r.relocate("node-b", 0L, RecoveryPriority.RELOCATION_CAN_REMAIN_NO).getTargetRelocatingShard

  test("a new replica waits"):
    assert(AspenServeFirstWait.waits(enabled = true, newReplica, open))

  test("a primary's and a replica's relocation targets wait"):
    assert(AspenServeFirstWait.waits(enabled = true, relocationTarget(startedPrimary), open))
    assert(AspenServeFirstWait.waits(enabled = true, relocationTarget(startedReplica), open))

  test("an index-only primary's relocation target does not wait: it has no local copy"):
    val indexOnly = initializing(true, RecoverySource.EmptyStoreRecoverySource.INSTANCE,
      Some(ShardRouting.Role.INDEX_ONLY)).moveToStarted(0L)
    assert(!AspenServeFirstWait.waits(enabled = true, relocationTarget(indexOnly), open))

  test("a primary's recovery from its store does not wait"):
    assert(!AspenServeFirstWait.waits(enabled = true,
      initializing(true, RecoverySource.EmptyStoreRecoverySource.INSTANCE), open))
    assert(!AspenServeFirstWait.waits(enabled = true,
      initializing(true, RecoverySource.ExistingStoreRecoverySource.INSTANCE), open))

  test("a closed index, an index that is not in Aspen, and a node not waiting, do not wait"):
    assert(!AspenServeFirstWait.waits(enabled = true, newReplica, indexSettings(closed = true)))
    assert(!AspenServeFirstWait.waits(enabled = true, newReplica, indexSettings(aspen = false)))
    assert(!AspenServeFirstWait.waits(enabled = false, newReplica, open))
    assert(!AspenServeFirstWait.waits(enabled = false, relocationTarget(startedPrimary), open))

  /** A copy whose `waitUntilLocal` takes its whole timeout, then answers `local()` */
  private final class SlowCopy(local: () => Boolean = () => false) extends AspenServeFirstWait.LocalCopy:
    val polls = new AtomicInteger
    val nudges = new AtomicInteger
    override def nudge(): Unit = nudges.incrementAndGet()
    override def waitUntilLocal(timeout: FiniteDuration): Boolean =
      polls.incrementAndGet()
      // Its whole timeout, rounded up, as the directory's own deadline does
      Thread.sleep(timeout.toMillis + 1)
      local()
    override def remoteBytes: Option[Long] = Some(1234L)

  /** A copy whose `waitUntilLocal` returns false at once: the floor holds its download back */
  private object FlooredCopy extends AspenServeFirstWait.LocalCopy:
    override def waitUntilLocal(timeout: FiniteDuration): Boolean = false
    override def remoteBytes: Option[Long] = Some(99L)

  /** A pool whose generic executor has one thread */
  private def withOneThread[T](body: ThreadPool => T): T =
    val pool = new TestThreadPool("aspen-serve-first-wait", Settings.builder()
      .put("thread_pool.generic.core", 1).put("thread_pool.generic.max", 1).build())
    try body(pool)
    finally ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)

  /** Runs one `await` of `copy`, up to `wait`, ended once `ended()`; the warnings logged, and how long it took */
  private def await(pool: ThreadPool, copy: AspenServeFirstWait.LocalCopy, wait: FiniteDuration,
                    ended: () => Boolean = () => false): (Seq[String], FiniteDuration) =
    val serveFirstWait = AspenServeFirstWait(enabled = true, () => wait, pool)
    LogCapture(classOf[AspenServeFirstWait]): messages =>
      val done = new CompletableFuture[Void]()
      val start = System.nanoTime()
      serveFirstWait.await(shardId, copy, wait, ended,
        ActionListener.wrap(done.complete(_), done.completeExceptionally(_)))
      done.get(30, TimeUnit.SECONDS)
      (messages().filter(_.contains("serves before it is local")), (System.nanoTime() - start).nanos)

  test("a local copy ends the wait at once, without a warning"):
    withOneThread: pool =>
      val (warnings, took) = await(pool, SlowCopy(() => true), 20.seconds)
      assert(warnings.isEmpty)
      assert(took < 5.seconds)

  test("at the time limit the copy serves, with a warning naming the shard, the bytes still remote and why"):
    withOneThread: pool =>
      val (warnings, took) = await(pool, SlowCopy(), 2.seconds)
      assert(took >= 2.seconds)
      assert(warnings.size == 1, warnings)
      val w = warnings.head
      assert(w.contains(shardId.toString), w)
      assert(w.contains("time limit"), w)
      assert(w.contains("1234 bytes"), w)

  test("while the floor holds the download back the copy serves at once, with a warning"):
    withOneThread: pool =>
      val (warnings, took) = await(pool, FlooredCopy, 20.seconds)
      assert(took < 5.seconds)
      assert(warnings.size == 1, warnings)
      assert(warnings.head.contains("free-space floor"), warnings.head)
      assert(warnings.head.contains("99 bytes"), warnings.head)

  test("a shard closed or a recovery cancelled ends the wait, without a warning"):
    withOneThread: pool =>
      val (warnings, took) = await(pool, SlowCopy(), 20.seconds, ended = () => true)
      assert(warnings.isEmpty, warnings)
      assert(took < 5.seconds)

  test("the pool's thread is free between steps"):
    withOneThread: pool =>
      val copy = SlowCopy()
      val serveFirstWait = AspenServeFirstWait(enabled = true, () => 8.seconds, pool)
      val done = new CompletableFuture[Void]()
      serveFirstWait.await(shardId, copy, 8.seconds, () => false,
        ActionListener.wrap(done.complete(_), done.completeExceptionally(_)))
      // The one generic thread runs another task while the wait goes on
      val ran = new CountDownLatch(1)
      Thread.sleep(500)
      pool.generic().execute(() => ran.countDown())
      assert(ran.await(3, TimeUnit.SECONDS), "the pool's only thread is held by the wait")
      assert(!done.isDone)
      done.get(30, TimeUnit.SECONDS)
      assert(copy.polls.get >= 2)
      // Each step nudges the mirror first, so failed downloads are retried while it waits
      assert(copy.nudges.get == copy.polls.get)

  test("a shard abandoned while its open is pending ends the wait at once, without waiting for the open"):
    withOneThread: pool =>
      // An open that never completes, as one held up to its outer bound
      val pending = AspenPendingDirectory("i/0", _ => Promise[Directory]().future)
      val polled = new AtomicInteger
      val done = new CompletableFuture[Void]()
      AspenServeFirstWait(enabled = true, () => 30.seconds, pool).afterOpen(pending, _ => polled.incrementAndGet(),
        ActionListener.wrap(done.complete(_), done.completeExceptionally(_)))
      Thread.sleep(200)
      assert(!done.isDone)
      pending.abandon()
      done.get(5, TimeUnit.SECONDS)
      assert(polled.get == 0)

  test("a step the closing node rejects fails the listener"):
    // The pool terminates during a step: scheduling the next one is rejected
    val pool = new TestThreadPool("aspen-serve-first-wait-closing")
    val done = new CompletableFuture[Void]()
    try
      AspenServeFirstWait(enabled = true, () => 30.seconds, pool).await(shardId, SlowCopy(), 30.seconds, () => false,
        ActionListener.wrap(done.complete(_), done.completeExceptionally(_)))
      Thread.sleep(300)
    finally ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
    val e = intercept[java.util.concurrent.ExecutionException](done.get(10, TimeUnit.SECONDS))
    assert(e.getCause.isInstanceOf[org.elasticsearch.common.util.concurrent.EsRejectedExecutionException], e.getCause)
