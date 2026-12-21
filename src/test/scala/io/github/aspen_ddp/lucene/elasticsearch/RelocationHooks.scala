package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.lucene.elasticsearch.TransportAspenPrimaryRelocationAction as Relocation
import org.elasticsearch.index.shard.ShardId
import org.scalatest.matchers.should.Matchers.*

import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

/** `TransportAspenPrimaryRelocationAction`'s test hooks, shared by suites that run in parallel in one JVM: the hooks
  * are JVM-wide, so each is installed once, here, and runs the actions registered for the index of the shard it is
  * called for. A test registers through its own `RelocationHooks.Registrations` and forgets them as it ends
  */
object RelocationHooks:
  /** A hook point of `TransportAspenPrimaryRelocationAction` (see each hook's scaladoc there) */
  enum Point:
    case BeforeRelocated, AfterPreFlush, BeforePrepareForHandoff, BeforeHandoff, AfterHandoffReply, OnHandoffReceived,
      BeforeTargetOpen, AfterTargetActivated, AfterStartReply

  /** The actions registered, by hook point and index UUID */
  private val actions = new ConcurrentHashMap[(Point, String), () => Unit]()

  private def dispatch(point: Point): ShardId => Unit =
    shardId => Option(actions.get((point, shardId.getIndex.getUUID))).foreach(_())

  Relocation.beforeRelocated = dispatch(Point.BeforeRelocated)
  Relocation.afterPreFlush = dispatch(Point.AfterPreFlush)
  Relocation.beforePrepareForHandoff = dispatch(Point.BeforePrepareForHandoff)
  Relocation.beforeHandoff = dispatch(Point.BeforeHandoff)
  Relocation.afterHandoffReply = dispatch(Point.AfterHandoffReply)
  Relocation.onHandoffReceived = dispatch(Point.OnHandoffReceived)
  Relocation.beforeTargetOpen = dispatch(Point.BeforeTargetOpen)
  Relocation.afterTargetActivated = dispatch(Point.AfterTargetActivated)
  Relocation.afterStartReply = dispatch(Point.AfterStartReply)

  /** One test's registrations, forgotten together by `reset` */
  final class Registrations:
    private val mine = ConcurrentHashMap.newKeySet[(Point, String)]()

    /** Runs `action` at `point` for every shard of `cluster`'s index `index`, replacing what this test registered
      * there; an exception it throws is the hook's
      */
    def on(point: Point, cluster: TestCluster, index: String)(action: => Unit): Unit =
      val key = (point, cluster.indexUUID(index))
      mine.add(key)
      actions.put(key, () => action): Unit

    /** Forgets every action this test registered */
    def reset(): Unit =
      mine.forEach(k => actions.remove(k): Unit)
      mine.clear()

  /** Holds the first thread that calls `hold` until `release` (at most a minute: a failing test never leaves a node's
    * thread blocked for good; an interrupted or expired hold throws, failing the step it holds)
    */
  final class Gate:
    private val first = new AtomicBoolean()
    private val reached = new CountDownLatch(1)
    private val released = new CountDownLatch(1)

    def hold(): Unit =
      if first.compareAndSet(false, true) then
        reached.countDown()
        if !released.await(60, TimeUnit.SECONDS) then
          throw new IllegalStateException("test: the gate was never released")

    /** Lets the held thread go on; idempotent */
    def release(): Unit = released.countDown()

    def awaitReached(within: scala.concurrent.duration.FiniteDuration = TestCluster.Timeout): Unit =
      withClue("the gate was never reached: "):
        reached.await(within.toMillis, TimeUnit.MILLISECONDS) shouldBe true

  /** A hook that throws once, then does nothing; `calls` counts its calls */
  final class FailOnce(what: String):
    val calls = new AtomicInteger()
    def apply(): Unit =
      if calls.incrementAndGet() == 1 then
        throw new IllegalStateException(s"test: $what")
