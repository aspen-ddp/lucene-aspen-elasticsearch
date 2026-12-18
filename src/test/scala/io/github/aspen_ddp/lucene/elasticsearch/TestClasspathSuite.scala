package io.github.aspen_ddp.lucene.elasticsearch

import org.scalatest.funsuite.AnyFunSuite

import scala.jdk.CollectionConverters.*

/** The test classpath mixes Elasticsearch's dependencies with Aspen's: checks that the mix is consistent */
class TestClasspathSuite extends AnyFunSuite:
  test("every Netty artifact on the test classpath is of one version"):
    // Each Netty jar records its artifact and version (META-INF/io.netty.versions.properties). Elasticsearch and Aspen
    // bring different Netty lines, whose module splits differ: a jar left at the other line overlaps classes of the
    // chosen one, and which copy loads would depend on classpath order
    val versions = io.netty.util.Version.identify().asScala.values.map(v => v.artifactId -> v.artifactVersion).toMap
    assert(versions.values.toSet.size == 1, versions.toSeq.sorted.mkString(", "))
