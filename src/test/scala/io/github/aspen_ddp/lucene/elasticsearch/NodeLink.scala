package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectReader, Transaction}

import java.io.IOException
import java.lang.reflect.{InvocationTargetException, Method, Proxy}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{ExecutionContext, Future}

/** One node's way to the Aspen system that a test's nodes share: `client` is `target` until the link is cut. From then
  * on Aspen hears nothing more from the node, and the node nothing from Aspen, as when its process is killed: reads and
  * transactions fail, a transaction being prepared never commits, and one sent already may commit, but the node does
  * not learn of it. So a node closed after its link is cut flushes nothing, and releases no lock, lease or heartbeat
  */
final class NodeLink(target: AspenClient)(using ExecutionContext):
  import NodeLink.*

  @volatile private var isCut = false

  /** Waited for before each transaction of the node starts. For a test to act at that moment */
  @volatile var beforeTransaction: () => Future[Unit] = NoWait

  /** The transactions left until the cut that `cutAt` asked for, and whether that one still commits */
  private val left = AtomicInteger(-1)
  @volatile private var commits = false
  @volatile private var counts: () => Boolean = () => true

  val client: AspenClient = wrap(target, classOf[AspenClient])

  def cut(): Unit = isCut = true

  def wasCut: Boolean = isCut

  /** Cuts the link at the node's transaction after the next `n` of those that `counted` holds for: before it is sent,
    * or with `committed`, once it has committed and before the node learns of it. `counted` is asked on the thread that
    * starts the transaction (`NodeLink.callers`), and the others, a heartbeat or a lease renewal say, go on as ever
    */
  def cutAt(n: Int, committed: Boolean)(counted: => Boolean): Unit =
    commits = committed
    counts = () => counted
    left.set(n)

  private def dead: IOException = new IOException(Message)

  private def alive[T](result: => Future[T]): Future[T] =
    if isCut then Future.failed(dead) else result.map(r => if isCut then throw dead else r)

  private def transact(prepare: Transaction => Future[Any], run: (Transaction => Future[Any]) => Future[Any])
      : Future[Any] =
    val last = left.get >= 0 && counts() && left.getAndDecrement() == 0
    if last && !commits then
      cut()
    def result = run(tx => alive(prepare(tx)))
    alive(if last then result.map { r => cut(); r } else result)

  private def wrap[T](of: T, as: Class[T]): T =
    as.cast(Proxy.newProxyInstance(as.getClassLoader, Array[Class[?]](as), (proxy, method, nullable) =>
      val args = Option(nullable).getOrElse(Array.empty[AnyRef])
      def call(args: Array[AnyRef] = args): AnyRef = invoke(of, method, args)
      method.getName match
        case "equals" => java.lang.Boolean.valueOf(proxy eq args(0))
        case "client" => client
        // A timer, not a message
        case "after" => call()
        case "transact" =>
          def start = transact(args(0).asInstanceOf[Transaction => Future[Any]], prepare =>
            call(Array(prepare, args(1))).asInstanceOf[Future[Any]])
          val wait = beforeTransaction
          if wait eq NoWait then start else wait().flatMap(_ => start)
        case "settledReader" | "settledReaderBy" | "withReadTimeout" =>
          wrap(call().asInstanceOf[ObjectReader], classOf[ObjectReader])
        case _ if method.getReturnType == classOf[Future[?]] => alive(call().asInstanceOf[Future[Any]])
        case _ => call()))

object NodeLink:
  /** The message of the `IOException` that everything fails with once the link is cut */
  val Message = "simulated crash: this node no longer reaches Aspen"

  /** Of a thread that starts a transaction: the methods of class `cls` that it is in, innermost first. A closure's name
    * begins with that of the method it is in
    */
  def callers(cls: String): Seq[String] =
    Thread.currentThread.getStackTrace.toSeq.filter(_.getClassName == cls).map(_.getMethodName)

  private val NoWait: () => Future[Unit] = () => Future.unit

  private def invoke(target: Any, method: Method, args: Array[AnyRef]): AnyRef =
    try method.invoke(target, args*)
    catch case e: InvocationTargetException => throw e.getCause
