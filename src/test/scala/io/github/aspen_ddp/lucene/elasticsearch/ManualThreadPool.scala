package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.core.TimeValue
import org.elasticsearch.threadpool.{Scheduler, ThreadPool}

import java.util.concurrent.{AbstractExecutorService, Delayed, Executor, ExecutorService, TimeUnit}

/** An Elasticsearch thread pool without threads, whose tasks run and whose time passes only when a test says so, on the
  * test's thread. Elasticsearch's own `DeterministicTaskQueue` needs its randomized runner. For one thread only
  */
final class ManualThreadPool extends ThreadPool:
  private final class Task(val due: Long, command: Runnable) extends Scheduler.ScheduledCancellable:
    private var cancelled = false
    def run(): Unit = if !cancelled then command.run()
    override def cancel(): Boolean =
      cancelled = true
      true
    override def isCancelled: Boolean = cancelled
    override def getDelay(unit: TimeUnit): Long = unit.convert(due - now, TimeUnit.MILLISECONDS)
    override def compareTo(other: Delayed): Int =
      getDelay(TimeUnit.MILLISECONDS).compare(other.getDelay(TimeUnit.MILLISECONDS))

  private var now = 0L
  // In the order added
  private var tasks = Vector.empty[Task]

  private def add(delay: Long, command: Runnable): Task =
    val task = Task(now + delay, getThreadContext.preserveContext(command))
    tasks :+= task
    task

  private object queue extends AbstractExecutorService:
    override def execute(command: Runnable): Unit = add(0, command)
    override def shutdown(): Unit = throw new UnsupportedOperationException
    override def shutdownNow(): java.util.List[Runnable] = throw new UnsupportedOperationException
    override def isShutdown: Boolean = false
    override def isTerminated: Boolean = false
    override def awaitTermination(timeout: Long, unit: TimeUnit): Boolean = false

  override def generic(): ExecutorService = queue
  override def executor(name: String): ExecutorService = queue
  override def schedule(command: Runnable, delay: TimeValue, executor: Executor): Scheduler.ScheduledCancellable =
    add(delay.millis, command)
  override def relativeTimeInMillis(): Long = now
  override def absoluteTimeInMillis(): Long = now

  /** Runs what is due, in order of time, and what that adds, without moving the time */
  def runDue(): Unit = advanceTo(now)

  /** Runs everything due by `time`, each at its own time, and leaves the time there */
  def advanceTo(time: Long): Unit =
    while tasks.exists(_.due <= time) do
      val next = tasks.minBy(_.due)
      tasks = tasks.filterNot(_ eq next)
      now = math.max(now, next.due)
      next.run()
    now = math.max(now, time)
