import sbtassembly.AssemblyPlugin.autoImport.*

// Aspen, lucene-aspen and the Elasticsearch fork are not published to a public repository: run "sbt publishLocal" in
// ../aspen and ../lucene-aspen, and "./gradlew publishToMavenLocal localDistro" in ../elasticsearch (branch
// lucene-on-aspen, built with JDK 21)
val aspenVersion = "0.6-SNAPSHOT"
val elasticsearchVersion = "9.7.0-SNAPSHOT"
val shadePrefix = "io.github.aspen_ddp.lucene.elasticsearch.shaded"

lazy val root = (project in file(".")).
  settings(
    name         := "lucene-aspen-elasticsearch",
    version      := "0.1-SNAPSHOT",
    scalaVersion := "3.7.3",
    organization := "io.github.aspen-ddp",

    scalacOptions ++= Seq("-feature", "-deprecation"),
    resolvers += Resolver.mavenLocal,

    libraryDependencies ++= Seq(
      // Lucene comes only from Elasticsearch (Provided, and its test framework): it must never be in the assembly
      ("io.github.aspen-ddp" %% "lucene-aspen" % "0.1-SNAPSHOT").excludeAll(ExclusionRule("org.apache.lucene")),
      // The test part has the fixtures that run a whole Aspen system in memory (IntegrationTestSuite)
      "io.github.aspen-ddp"  %% "aspen"         % aspenVersion % "test->test",
      "org.elasticsearch"    %  "elasticsearch" % elasticsearchVersion % Provided,
      // Without the randomized runner, which these tests cannot use: with its jar on the classpath, Elasticsearch's
      // Randomness takes every random source from the runner's context and fails on any thread outside it, as an
      // in-process cluster's are (TestCluster). Lucene's test framework goes too: it needs the runner, and its codecs,
      // registered through SPI, would then fail to load in every Lucene index
      ("org.elasticsearch.test" % "framework" % elasticsearchVersion % Test)
        .exclude("com.carrotsearch.randomizedtesting", "randomizedtesting-runner")
        .exclude("org.apache.lucene", "lucene-test-framework"),
      // Elasticsearch logs through log4j-core (Elasticsearch's version);
      // src/test/resources/log4j2-test.properties keeps test output to warnings
      "org.apache.logging.log4j" % "log4j-core" % "2.26.1" % Test,
      "org.scalatest"        %% "scalatest"     % "3.2.18" % Test,
    ),

    Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-W", "10", "5"),
    Test / fork := true,
    Test / testForkedParallel := true,
    Test / javaOptions ++= "-ea" +: quietJvm,
    Test / javaOptions += s"-Djava.util.logging.config.file=${(Test / resourceDirectory).value / "logging.properties"}",

    // One jar of this project and its runtime dependencies. Provided dependencies (Elasticsearch, so Lucene) are left
    // out
    assembly / assemblyJarName := s"${name.value}-${version.value}-assembly.jar",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "versions", _*) => MergeStrategy.first
      case PathList("META-INF", "services", _*) => MergeStrategy.concat
      // Netty's native libraries (QUIC's quiche, which Aspen's client cannot run without, and the epoll transport):
      // Netty loads them from here. Each platform's file has its own name
      case PathList("META-INF", "native", _*)   => MergeStrategy.first
      case PathList("META-INF", _*)             => MergeStrategy.discard
      case "module-info.class"                  => MergeStrategy.discard
      case _                                    => MergeStrategy.first
    },
    // Bundled libraries whose classes clash with Elasticsearch's own (jar hell) are shaded: see shadedPackages below.
    // zstd-jni is bundled unshaded: its JNI methods are bound by class name, and Elasticsearch's lib/ does not have it
    assembly / assemblyShadeRules := shadedPackages.map(p => ShadeRule.rename(s"$p.**" -> s"$shadePrefix.$p.@1").inAll),

    pluginZip := {
      val jar = assembly.value
      val v = version.value
      val dir = target.value / "plugin"
      IO.delete(dir)
      val res = (Compile / resourceDirectory).value
      val descriptor = IO.read(res / "plugin-descriptor.properties")
        .replace("@version@", v)
        .replace("@description@", "Stores Elasticsearch shard translogs and Lucene indexes in Aspen through lucene-aspen")
      IO.write(dir / "plugin-descriptor.properties", descriptor)
      IO.copyFile(res / "entitlement-policy.yaml", dir / "entitlement-policy.yaml")
      IO.copyFile(jar, dir / jar.getName)
      val zip = target.value / s"${name.value}-$v.zip"
      IO.zip(Path.allSubpaths(dir), zip, None)
      streams.value.log.info(s"Built $zip")
      zip
    },
  )

lazy val pluginZip = taskKey[File]("Builds the Elasticsearch plugin zip")

// Packages to shade, found by scripts/check-plugin-loads.sh: the one list of them (docs/Design.md points here). Each
// clashes with the jar of Elasticsearch's lib/ named beside it
lazy val shadedPackages: Seq[String] = Seq()

// JVM options that keep test output clean: Lucene's Vector API, and the JDK's warnings about zstd-jni's native library
// and Scala's use of sun.misc.Unsafe (both from Aspen's dependencies). --sun-misc-unsafe-memory-access needs JDK 23+
lazy val quietJvm = Seq("--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED",
  "--sun-misc-unsafe-memory-access=allow")
