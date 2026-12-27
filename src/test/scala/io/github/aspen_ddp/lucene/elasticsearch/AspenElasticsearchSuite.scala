package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestLoggingConfig}
import io.github.aspen_ddp.aspen.client.{ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon}
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, IndexConfig}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.IOUtils
import org.elasticsearch.plugins.Plugin

import java.nio.file.Files
import scala.concurrent.{Await, ExecutionContext, Future, blocking}
import scala.concurrent.duration.*

/** Base of the suites that run against an in-memory Aspen system. The pool stores objects with a RandomAccessReedSolomon
  * IDA, as lucene-aspen requires (append and range reads).
  */
abstract class AspenElasticsearchSuite extends IntegrationTestSuite:
  // Silences logging in the forked test JVM, as Aspen's suites do
  TestLoggingConfig
  // Elasticsearch's classes log from their static initializers
  EsLogging.ensure()

  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)

  def poolAllocatorId: ObjectAllocatorId = PoolObjectAllocatorId(radicle.poolId)

  /** A new lucene-aspen index in the test's Aspen system, its objects `chunkSize` bytes */
  def newIndex(name: String = testName, chunkSize: Int = 4096): Future[AspenIndex] =
    AspenIndex.create(client, name, IndexConfig(poolAllocatorId, poolAllocatorId, chunkSize))(using executionContext)

  /** Runs a blocking call off the test's own execution context. A `LinkageError` (a class Elasticsearch's test classes
    * could not load or initialise) fails the test, rather than leaving its future incomplete
    */
  def blockingly[T](fn: => T): Future[T] =
    Future(blocking(try fn catch case e: LinkageError => throw new RuntimeException(e)))(using ExecutionContext.global)

  /** Runs `body` on a `TestCluster` of `nodes` nodes in a scratch directory; then closes the cluster and deletes the
    * directory. All of it runs `blockingly`, so the in-memory Aspen system, which runs on this suite's
    * `executionContext`, keeps running
    */
  def withCluster[T](nodes: Int, settings: Settings = Settings.EMPTY, nodeSettings: Int => Settings = _ => Settings.EMPTY,
                     plugins: Seq[Class[? <: Plugin]] = Seq.empty)
                    (body: TestCluster => T): Future[T] =
    blockingly:
      val dir = Files.createTempDirectory("aspen-test-cluster")
      try
        val cluster = TestCluster(nodes, dir, settings, nodeSettings, plugins)
        try body(cluster)
        finally cluster.close()
      finally IOUtils.rm(dir)

  /** The term record of `cluster`, which is in the cluster state mode, read past its nodes */
  def openTermRecord(cluster: TestCluster): AspenTermRecord =
    given ExecutionContext = executionContext
    val node = AspenNode(client, TestAspenSystems.get(cluster.systemId.get).config, clusterOptions())
    Await.result(AspenTermRecord.openOrCreate(node, cluster.clusterName), 30.seconds)

  /** What `openTermRecord` holds now */
  def termRecord(cluster: TestCluster): TermState = Await.result(openTermRecord(cluster).read(), 30.seconds)

  /** The directory options of test clusters' shards: the nodes' own (`AspenNode.directoryOptions`), with leases of
    * `leaseExpiry` (3 s by default, so a crashed node's lease runs out within a test; no shorter, as renewals have
    * stalled for 1.5 s under the whole test run's load) and lucene-aspen's renewal interval scaled to it
    */
  def clusterOptions(leaseExpiry: FiniteDuration = 3.seconds): DirectoryOptions =
    val o = AspenNode.directoryOptions("test-cluster")
    o.copy(leaseExpiry = leaseExpiry, leaseRenewInterval = leaseExpiry / 3,
      lockWait = leaseExpiry + leaseExpiry / 3)

  /** Runs `body` on a `TestCluster` of `nodes` nodes over this test's in-memory Aspen system (shard indexes on the test
    * pool, with `chunkSize` chunks), in a scratch directory; then closes the cluster, forgets the system's registration
    * and deletes the directory. All of it runs `blockingly`, so the in-memory system keeps running. `firstNodes`,
    * `await` and `seeds` are `TestCluster`'s; without `reachable`, the nodes start unable to connect to Aspen
    * (`TestAspenSystems.setReachable`)
    */
  def withAspenCluster[T](nodes: Int, options: DirectoryOptions = clusterOptions(), chunkSize: Int = 64 * 1024,
                          settings: Settings = Settings.EMPTY, nodeSettings: Int => Settings = _ => Settings.EMPTY,
                          plugins: Seq[Class[? <: Plugin]] = Seq.empty,
                          firstNodes: Option[Int] = None, await: Boolean = true, reachable: Boolean = true,
                          seeds: Option[Int => Seq[Int]] = None)
                         (body: TestCluster => T): Future[T] =
    given ExecutionContext = executionContext
    val systemId = TestAspenSystems.register(client, IndexConfig(poolAllocatorId, poolAllocatorId, chunkSize), options)
    TestAspenSystems.setReachable(systemId, reachable)
    blockingly:
      val dir = Files.createTempDirectory("aspen-test-cluster")
      try
        val cluster = TestCluster(nodes, dir, settings, nodeSettings, plugins, Some(systemId), firstNodes, await,
          seeds)
        try body(cluster)
        finally cluster.close()
      finally
        TestAspenSystems.unregister(systemId)
        IOUtils.rm(dir)
