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

    // One Netty line on the test classpath. Elasticsearch's test framework brings its transport with Netty 4.1, Aspen
    // brings 4.2, which splits netty-codec into codec-base and others: left alone, sbt keeps 4.1's netty-codec and
    // netty-codec-http beside 4.2's jars, with classes in both. These two move to 4.2 (whose netty-codec carries the
    // split modules), which Elasticsearch's transport runs on in these tests. In a real node the two never meet: the
    // transport module and this plugin have their own class loaders. TestClasspathSuite checks there is one version
    dependencyOverrides ++= Seq("netty-codec", "netty-codec-http").map(a => "io.netty" % a % "4.2.19.Final" % Test),

    Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-W", "10", "5"),
    Test / fork := true,
    Test / testForkedParallel := true,
    Test / javaOptions ++= "-ea" +: quietJvm,
    Test / javaOptions += s"-Djava.util.logging.config.file=${(Test / resourceDirectory).value / "logging.properties"}",
    // Elasticsearch loads its native libraries (libvec, for every shard's codec; libzstd) from es.nativelibs.path, which
    // its own test runs set. They are not in the published jars: they come from the fork's local distribution
    Test / javaOptions += s"-Des.nativelibs.path=${nativeLibsPath.value}",
    // Several nodes in one JVM: Netty's processor count may be set only once, so nodes leave it alone, as in
    // Elasticsearch's own test runs
    Test / javaOptions += "-Des.set.netty.runtime.available.processors=false",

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

    // The descriptor, filled in from this build's values: generated as a resource, so the tests read the file the zip
    // carries (AspenPluginSuite)
    pluginDescriptor := {
      val out = (Compile / resourceManaged).value / "plugin-descriptor.properties"
      val text = IO.read(baseDirectory.value / "src" / "main" / "plugin" / "plugin-descriptor.properties")
        .replace("@version@", version.value)
        .replace("@elasticsearchVersion@", elasticsearchVersion.stripSuffix("-SNAPSHOT"))
        .replace("@description@", "Stores Elasticsearch shard translogs and Lucene indexes in Aspen through lucene-aspen")
      IO.write(out, text)
      out
    },
    Compile / resourceGenerators += Def.task(Seq(pluginDescriptor.value)),

    pluginZip := {
      val jar = assembly.value
      val v = version.value
      val dir = target.value / "plugin"
      IO.delete(dir)
      val res = (Compile / resourceDirectory).value
      IO.copyFile(pluginDescriptor.value, dir / "plugin-descriptor.properties")
      IO.copyFile(res / "entitlement-policy.yaml", dir / "entitlement-policy.yaml")
      IO.copyFile(jar, dir / jar.getName)
      val zip = target.value / s"${name.value}-$v.zip"
      IO.zip(Path.allSubpaths(dir), zip, None)
      streams.value.log.info(s"Built $zip")
      zip
    },
  )

lazy val pluginZip = taskKey[File]("Builds the Elasticsearch plugin zip")
lazy val pluginDescriptor = taskKey[File]("The plugin descriptor, filled in from this build's values")

// The fork's checkout ("./gradlew localDistro" builds its distribution), as scripts/check-plugin-loads.sh is given it
lazy val elasticsearchCheckout = settingKey[File]("The Elasticsearch fork's checkout")
ThisBuild / elasticsearchCheckout := file(sys.env.getOrElse("ELASTICSEARCH_CHECKOUT", "../elasticsearch"))

// This platform's native libraries in the fork's local distribution
lazy val nativeLibsPath = taskKey[File]("Elasticsearch's native libraries for this platform")
ThisBuild / nativeLibsPath := {
  // build.sbt is Scala 2: braces around match cases
  val os = sys.props("os.name").toLowerCase match {
    case n if n.startsWith("linux") => "linux"
    case n if n.startsWith("mac")   => "darwin"
    case n                          => sys.error(s"no Elasticsearch native libraries for $n")
  }
  val arch = sys.props("os.arch") match {
    case "amd64" | "x86_64" => "x64"
    case "aarch64"          => "aarch64"
    case a                  => sys.error(s"no Elasticsearch native libraries for $a")
  }
  // The most recently built local distribution, as scripts/check-plugin-loads.sh picks it
  val dist = (elasticsearchCheckout.value / "build" / "distribution" / "local" * "elasticsearch-*").get
    .sortBy(-_.lastModified)
  val dir = dist.headOption.map(_ / "lib" / "platform" / s"$os-$arch").filter(_.isDirectory).getOrElse(
    sys.error(s"no local distribution in ${elasticsearchCheckout.value}: run ./gradlew localDistro there"))
  dir
}

// Packages to shade, found by scripts/check-plugin-loads.sh: the one list of them (docs/Design.md points here). Each
// clashes with the jar of Elasticsearch's lib/ named beside it
lazy val shadedPackages: Seq[String] = Seq()

// JVM options that keep test output clean: Lucene's Vector API, and the JDK's warnings about zstd-jni's native library
// and Scala's use of sun.misc.Unsafe (both from Aspen's dependencies). --sun-misc-unsafe-memory-access needs JDK 23+
lazy val quietJvm = Seq("--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED",
  "--sun-misc-unsafe-memory-access=allow")
