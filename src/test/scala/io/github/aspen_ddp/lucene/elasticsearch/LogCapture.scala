package io.github.aspen_ddp.lucene.elasticsearch

import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.{LogEvent, Logger}
import org.elasticsearch.common.logging.Loggers

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/** The messages logged by `cls`'s logger (on every node in this JVM) while `body` runs, at info and above: the logger's
  * level is lowered to info meanwhile (the test configuration logs warnings only)
  */
object LogCapture:
  def apply[T](cls: Class[?])(body: (() => Seq[String]) => T): T =
    val messages = ConcurrentLinkedQueue[String]()
    val appender = new AbstractAppender(s"capture-${cls.getSimpleName}", null, null, true, Property.EMPTY_ARRAY):
      override def append(event: LogEvent): Unit = messages.add(event.getMessage.getFormattedMessage)
    appender.start()
    val logger = LogManager.getLogger(cls).asInstanceOf[Logger]
    val level = logger.getLevel
    Loggers.setLevel(logger, Level.INFO)
    Loggers.addAppender(logger, appender)
    try body(() => messages.asScala.toSeq)
    finally
      Loggers.removeAppender(logger, appender)
      Loggers.setLevel(logger, level)
      appender.stop()
