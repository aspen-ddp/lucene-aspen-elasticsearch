package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.common.util.concurrent.{AbstractRunnable, EsRejectedExecutionException}
import org.elasticsearch.core.TimeValue
import org.elasticsearch.threadpool.{Scheduler, ThreadPool}

import java.util.concurrent.{AbstractExecutorService, Delayed, Executor, ExecutorService, TimeUnit}

/** An Elasticsearch thread pool without threads, whose tasks run and whose time passes only when a test says so, on the
  * test's thread. Elasticsearch's own `DeterministicTaskQueue` needs its randomized runner. For one thread only
  */
final class ManualThreadPool extends ThreadPool:
  /** Whether `schedule` rejects, as once the node has shut its scheduler down */
  var rejectsSchedules = false

  /** Whether the executors reject, as once they are shut down: what is given to them, and scheduled tasks when due */
  var rejectsTasks = false

  /** Runs at each request for the generic pool, and may throw */
  var onGeneric: () => Unit = () => ()

  private final class Task(val due: Long, command: Runnable, scheduled: Boolean) extends Scheduler.ScheduledCancellable:
    private var cancelled = false
    def run(): Unit =
      if !cancelled then
        command match
          case r: AbstractRunnable if scheduled && rejectsTasks => r.onRejection(rejection)
          // Elasticsearch only logs this
          case _ if scheduled && rejectsTasks => ()
          case _ => command.run()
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

  private def rejection = new EsRejectedExecutionException("shut down", true)

  private def add(delay: Long, command: Runnable, scheduled: Boolean): Task =
    val task = Task(now + delay, getThreadContext.preserveContext(command), scheduled)
    tasks :+= task
    task

  private object queue extends AbstractExecutorService:
    override def execute(command: Runnable): Unit =
      command match
        case r: AbstractRunnable if rejectsTasks => r.onRejection(rejection)
        case _ if rejectsTasks => throw rejection
        case _ => add(0, command, scheduled = false)
    override def shutdown(): Unit = throw new UnsupportedOperationException
    override def shutdownNow(): java.util.List[Runnable] = throw new UnsupportedOperationException
    override def isShutdown: Boolean = false
    override def isTerminated: Boolean = false
    override def awaitTermination(timeout: Long, unit: TimeUnit): Boolean = false

  override def generic(): ExecutorService =
    onGeneric()
    queue
  override def executor(name: String): ExecutorService = queue
  override def schedule(command: Runnable, delay: TimeValue, executor: Executor): Scheduler.ScheduledCancellable =
    if rejectsSchedules then
      throw rejection
    add(delay.millis, command, scheduled = true)
  override def relativeTimeInMillis(): Long = now
  override def absoluteTimeInMillis(): Long = now

  /** Runs what is due, in order of time, and what that adds, without moving the time */
  def runDue(): Unit = advanceTo(now)

  /** Moves the time on without running anything, as a pause of the process does: what falls due runs late */
  def pause(millis: Long): Unit = now += millis

  /** Runs everything due by `time`, each at its own time, and leaves the time there */
  def advanceTo(time: Long): Unit =
    while tasks.exists(_.due <= time) do
      val next = tasks.minBy(_.due)
      tasks = tasks.filterNot(_ eq next)
      now = math.max(now, next.due)
      next.run()
    now = math.max(now, time)
