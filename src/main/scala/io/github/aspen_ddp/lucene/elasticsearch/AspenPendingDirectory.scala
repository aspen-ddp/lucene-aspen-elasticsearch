package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.lucene.store.{Directory, IOContext, IndexInput, IndexOutput, Lock}

import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

/** A shard's directory while its Aspen open runs in the background: `AspenDirectoryFactory.newDirectory` returns at
  * once, on the cluster applier thread, and the first call that needs the directory (the shard's recovery, on the
  * generic pool) waits for the open. The wait has no bound of its own: the open is bounded (the node's connection
  * wait, then the factory's outer bound on the open).
  *
  * A failed open fails every call with an `IOException` naming the index, as a failing directory would, so the shard's
  * recovery fails and Elasticsearch's allocation retries try again. Closing before the open completes closes the
  * directory when it does, releasing its lease (crash-only: an abandoned lease expires on its own).
  *
  * Elasticsearch closes a store only once its last reference goes, and a shard's recovery holds one while it waits for
  * the open, so a shard removed meanwhile (its index deleted, say) is not closed until the open completes. `abandon`,
  * called as the shard is closed, tells the open the shard no longer wants the directory, so it never creates the
  * shard's Aspen index, and fails the calls waiting for an open still pending, so the recovery ends at once
  *
  * @param name  the shard's Aspen index name, for messages
  * @param start starts the open, given whether the shard still wants the directory (false once abandoned or closed):
  *              the shard's directory, its lock token set
  */
final class AspenPendingDirectory(name: String, start: (() => Boolean) => Future[Directory]) extends Directory:
  private val closed = new AtomicBoolean(false)
  private val abandoned = Promise[Directory]()
  private val opened: Future[Directory] = start(() => !closed.get && !abandoned.isCompleted)

  /** The shard no longer wants the directory: its open never creates the shard's Aspen index, and calls waiting for an
    * open still pending fail at once. An open that has completed is unaffected (its directory stays usable until
    * `close`)
    */
  def abandon(): Unit =
    abandoned.tryFailure(new IOException(s"The shard was closed before the Aspen directory of $name opened"))

  /** The open: the shard's directory, or its failure. Never waits */
  def opening: Future[Directory] = opened

  /** The open, or its abandonment, whichever comes first: the shard's directory, or a failure (the open's, or an
    * `IOException` once abandoned). Never waits
    */
  def openedOrAbandoned: Future[Directory] =
    if opened.isCompleted then opened
    else Future.firstCompletedOf(Seq(opened, abandoned.future))(using ExecutionContext.parasitic)

  /** Whether the open has completed successfully */
  def isOpen: Boolean = opened.value.exists(_.isSuccess)

  /** Whether `close` has been called */
  def isClosed: Boolean = closed.get

  /** The opened directory, waiting for the open; `IOException` if it failed */
  def directory: Directory =
    // The open is bounded (the connection wait, then `AspenDirectoryFactory`'s outer bound on the open itself)
    val result =
      try Try(Await.result(openedOrAbandoned, Duration.Inf))
      catch
        case e: InterruptedException =>
          // Try does not catch it (not NonFatal): a Directory method may throw only IOException
          Thread.currentThread.interrupt()
          throw new IOException(s"Interrupted waiting for the Aspen directory of $name", e)
    result match
      case Success(d) => d
      case Failure(e: IOException) => throw e
      case Failure(e) => throw new IOException(s"Opening the Aspen directory of $name", e)

  override def listAll(): Array[String] = directory.listAll()
  override def deleteFile(n: String): Unit = directory.deleteFile(n)
  override def fileLength(n: String): Long = directory.fileLength(n)
  override def createOutput(n: String, context: IOContext): IndexOutput = directory.createOutput(n, context)
  override def createTempOutput(prefix: String, suffix: String, context: IOContext): IndexOutput =
    directory.createTempOutput(prefix, suffix, context)
  override def sync(names: java.util.Collection[String]): Unit = directory.sync(names)
  override def syncMetaData(): Unit = directory.syncMetaData()
  override def rename(source: String, dest: String): Unit = directory.rename(source, dest)
  override def openInput(n: String, context: IOContext): IndexInput = directory.openInput(n, context)
  override def obtainLock(n: String): Lock = directory.obtainLock(n)
  override def getPendingDeletions: java.util.Set[String] = directory.getPendingDeletions

  /** Closes the directory now if it is open, otherwise once it opens; a failed open has nothing to close */
  override def close(): Unit =
    if closed.compareAndSet(false, true) then
      opened.value match
        case Some(Success(d)) => d.close()
        case Some(Failure(_)) => ()
        case None => opened.foreach(d => Try(d.close()))(using ExecutionContext.parasitic)

  override def toString: String = s"AspenPendingDirectory($name)"
