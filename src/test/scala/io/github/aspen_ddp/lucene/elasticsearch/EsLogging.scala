package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.common.logging.LogConfigurator

/** Installs Elasticsearch's logging facade once, for code that logs through it outside a node (ESCF's encoder, an
  * engine): ESTestCase's static initializer installs it, and these tests run outside ESTestCase. Log4j itself is
  * configured by log4j2-test.properties
  */
object EsLogging:
  LogConfigurator.configureESLogging()

  /** Forces the installation above */
  def ensure(): Unit = ()
