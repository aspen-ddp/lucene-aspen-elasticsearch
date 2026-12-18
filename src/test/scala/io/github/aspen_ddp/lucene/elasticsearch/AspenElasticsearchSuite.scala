package io.github.aspen_ddp.lucene.elasticsearch

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestLoggingConfig}
import io.github.aspen_ddp.aspen.client.{ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon}
import io.github.aspen_ddp.lucene.{AspenIndex, IndexConfig}
import org.elasticsearch.common.settings.Settings
import org.elasticsearch.core.IOUtils
import org.elasticsearch.plugins.Plugin

import java.nio.file.Files
import scala.concurrent.{ExecutionContext, Future, blocking}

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
