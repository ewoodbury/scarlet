ThisBuild / organization := "com.ewoodbury"
// Latest stable Scala 3.9 LTS on Maven Central (3.9.1 is only an RC).
// A 3.10 compiler can read this TASTy; a 3.9 compiler cannot read 3.10 TASTy.
ThisBuild / scalaVersion := "3.9.0"
// 3.10.1 is not a published floor. It is listed so `++3.10.1` is a real switch.
// Without this, sbt falls back to 3.9.0 and the forward check compiles nothing new.
ThisBuild / crossScalaVersions := Seq("3.9.0", "3.10.1")
ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / description := "A single-node, typed, columnar data processing engine for Scala 3."
ThisBuild / homepage := Some(url("https://github.com/ewoodbury/scarlet"))
ThisBuild / licenses := Seq(License.MIT)
ThisBuild / scmInfo := Some(
  ScmInfo(
    url("https://github.com/ewoodbury/scarlet"),
    "scm:git:https://github.com/ewoodbury/scarlet.git",
  ),
)
ThisBuild / developers := List(
  Developer("ewoodbury", "Ethan Woodbury", "", url("https://github.com/ewoodbury")),
)

// AGENTS.md asks for about 1000 lines. This is the hard cap, with room for a focused file to grow.
val maxScalaFileLines = 1200

// scarlet-tests splits into this many JVMs. The ForkedTestGroup cap below matches it.
val testShardCount = 2

// Enforced as compile errors across all projects.
val warnedWarts = Warts.allBut(
  Wart.Any,
  Wart.AsInstanceOf,
  Wart.ImplicitParameter,
  Wart.Overloading,
  Wart.NonUnitStatements,
  Wart.Throw,
  Wart.While,
  Wart.Return,
  Wart.IsInstanceOf,
  Wart.OptionPartial,
  Wart.TryPartial,
  Wart.EitherProjectionPartial,
  Wart.ArrayEquals,
  Wart.ImplicitConversion,
  Wart.Serializable,
  Wart.JavaSerializable,
  Wart.Product,
  Wart.LeakingSealed,
  Wart.PublicInference,
  Wart.Option2Iterable,
  Wart.StringPlusAny,
  Wart.JavaConversions,
  Wart.Recursion,
  Wart.Enumeration,
  Wart.ExplicitImplicitTypes,
  Wart.SizeIs,
  Wart.DefaultArguments,
  // WartRemover 3.6 (the release built for Scala 3.10) checks `==`/`!=` at about 2,700 sites 3.3
  // did not see, and adds ForeachEntry. Both are off for the upgrade. This also stops enforcing
  // Equals at the sites 3.3 checked (the existing suppressions); turning it back on is its own PR.
  Wart.Equals,
  Wart.ForeachEntry,
)

lazy val checkFileLength = taskKey[Unit](
  "Fail if a hand-written Scala source exceeds maxScalaFileLines",
)

lazy val compileModuleInfo = taskKey[Unit](
  "Compile src/main/jpms/module-info.java into the Compile class directory",
)

lazy val jpmsExtraModules = taskKey[Seq[File]](
  "Class directories required statically that are not on this project's classpath",
)

lazy val dropStaleModuleInfo = taskKey[Unit](
  "Remove module-info.class so a later javac of ordinary sources is not a modular compile",
)

lazy val licenseMappings = Def.setting {
  val license = (ThisBuild / baseDirectory).value / "LICENSE"
  if (license.exists) Seq(license -> "META-INF/LICENSE") else Seq.empty[(File, String)]
}

lazy val commonSettings = Seq(
  semanticdbEnabled := true,
  scalacOptions ++= List(
    // Emit JDK 17 bytecode (classfile major 61) even when compiled on CI's JDK 25.
    "-release:17",
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Wunused:all",
    "-Werror",
    // E029: a new enum case without a match arm is a compile error, not a runtime MatchError.
    "-Wconf:name=PatternMatchExhaustivity:e",
    // Real compiler warnings, not wartremover: deprecations, feature/unchecked, unreachable cases,
    // unused params/imports, value discard / non-unit statements, unset vars.
    // Catching Throwable (E235) is version-specific; see the split below.
    "-Wconf:cat=deprecation:e",
    "-Wconf:cat=feature:e",
    "-Wconf:cat=unchecked:e",
    "-Wconf:id=E030:e",
    "-Wconf:id=E121:e",
    "-Wconf:id=E175:e",
    "-Wconf:id=E176:e",
    "-Wconf:id=E198:e",
    // E235 is not a Scala 3.9 message id. Leaving id=E235 in this list makes 3.9
    // reject the whole -Wconf configuration. The 3.10 filter is added below.
    "-Wconf:msg=unset local variable:e",
  ),
  // E235 is the Scala 3.10 "catching Throwable" warning. Site @nowarn("id=E235")
  // annotations keep the intentional catches (close files on OOM, capture a worker
  // failure) and a new unsuppressed site still fails. Scala 3.9 does not emit E235,
  // so those annotations warn "Unknown error message number"; silence only that.
  scalacOptions ++= {
    val minor = CrossVersion.partialVersion(scalaVersion.value) match {
      case Some((3, n)) => n
      case _            => 0L
    }
    if (minor >= 10) Seq("-Wconf:id=E235:e")
    else Seq("-Wconf:msg=Unknown error message number:s")
  },
  // Main library code enforces no discarded values or non-unit statements; Test omits these
  // because ScalaTest assertions return Assertion rather than Unit.
  Compile / scalacOptions ++= List(
    "-Wvalue-discard",
    "-Wnonunit-statement",
  ),
  Test / scalacOptions --= List(
    "-Wvalue-discard",
    "-Wnonunit-statement",
  ),
  // Run tests sequentially to avoid cross-suite state interference
  Test / parallelExecution := false,
  // Type erasure policy: asInstanceOf and Any-inference are compile errors. The named
  // boundaries, and the rule for a new site, are in docs/ARCHITECTURE.md ("Type erasure policy").
  wartremoverErrors ++= Seq(Wart.AsInstanceOf, Wart.Any) ++ warnedWarts,
  checkFileLength := {
    val maxLines = maxScalaFileLines
    val sources =
      ((Compile / unmanagedSources).value ++ (Test / unmanagedSources).value)
        .filter(_.getName.endsWith(".scala"))
    val over = sources.flatMap { file =>
      val count = sbt.IO.readLines(file).length
      if (count > maxLines) Some(s"${file.getPath} ($count lines)") else None
    }
    if (over.nonEmpty) {
      sys.error(
        s"Scala sources exceed $maxLines lines. Split the file.\n" + over.mkString("\n"),
      )
    }
  },
  // Every published jar carries the repository license.
  Compile / packageBin / mappings ++= licenseMappings.value,
  Compile / packageSrc / mappings ++= licenseMappings.value,
  // A leftover module-info.class makes javac compile the next Java source as that module,
  // without the module path this build passes only to compileModuleInfo.
  dropStaleModuleInfo := {
    val info = (Compile / classDirectory).value / "module-info.class"
    if (info.exists) IO.delete(info)
  },
  Compile / compile := (Compile / compile).dependsOn(checkFileLength, dropStaleModuleInfo).value,
  Test / compile := (Test / compile).dependsOn(checkFileLength).value,
  // Projects that ship a descriptor override this. The default refuses a forgotten file.
  compileModuleInfo := {
    val src = baseDirectory.value / "src" / "main" / "jpms" / "module-info.java"
    if (src.exists)
      sys.error(s"${src.getPath} exists but this project did not define compileModuleInfo")
  },
  jpmsExtraModules := Seq.empty,
  Compile / packageBin := (Compile / packageBin).dependsOn(compileModuleInfo).value,
)

lazy val scalatest = "org.scalatest" %% "scalatest" % "3.2.17"

// Scala compiles first. module-info.java is not a normal source: javac would see it before the
// Scala classes exist and would treat the compile as a module with empty packages. This task
// patches the class directory and resolves dependencies as modules.
def jpmsModuleInfo(moduleName: String): Def.Initialize[Task[Unit]] = Def.task {
  val log = streams.value.log
  val classDir = (Compile / classDirectory).value
  val deps = (Compile / dependencyClasspath).value.map(_.data)
  val _ = (Compile / compile).value
  val src = baseDirectory.value / "src" / "main" / "jpms" / "module-info.java"
  if (!src.exists) sys.error(s"missing ${src.getPath} for $moduleName")
  val own = classDir.getCanonicalFile
  val entries = deps.map(_.getCanonicalFile).filter { file =>
    file != own && (
      (file.isDirectory && (file / "module-info.class").exists) ||
        (file.isFile && file.getName.endsWith(".jar"))
    )
  }
  val missing = deps.filter { file =>
    file.isDirectory && file.getCanonicalFile != own && !(file / "module-info.class").exists
  }
  if (missing.nonEmpty)
    sys.error(
      "JPMS dependency class directories have no module-info.class: " + missing.mkString(", "),
    )
  val extra = jpmsExtraModules.value.map(_.getCanonicalFile).filter { file =>
    (file / "module-info.class").exists
  }
  val wanted = jpmsExtraModules.value
  if (extra.size != wanted.size)
    sys.error("JPMS static module is missing module-info.class: " + wanted.mkString(", "))
  val modulePath =
    (entries ++ extra).distinct.map(_.getAbsolutePath).mkString(java.io.File.pathSeparator)
  val javac = new File(sys.props("java.home"), "bin/javac")
  val cmd = Seq(
    javac.getAbsolutePath,
    "--release",
    "17",
    "--patch-module",
    s"$moduleName=${classDir.getAbsolutePath}",
    "--module-path",
    modulePath,
    "-d",
    classDir.getAbsolutePath,
    src.getAbsolutePath,
  )
  log.info(s"Compiling module-info for $moduleName")
  val exit = scala.sys.process.Process(cmd).run().exitValue()
  if (exit != 0) sys.error(s"module-info compile failed for $moduleName (exit $exit)")
}

// User-facing API (clean interface)
lazy val `scarlet-api` = (project in file("modules/scarlet-api"))
  .settings(
    name := "scarlet-api",
    commonSettings,
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet.api",
    ),
    compileModuleInfo := Def
      .sequential(
        `scarlet-core` / compileModuleInfo,
        jpmsModuleInfo("com.ewoodbury.scarlet.api"),
      )
      .value,
  )
  .dependsOn(`scarlet-core`)

// Core model and logical plan
lazy val `scarlet-core` = (project in file("modules/scarlet-core"))
  .settings(
    name := "scarlet-core",
    commonSettings,
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet.core",
    ),
    compileModuleInfo := jpmsModuleInfo("com.ewoodbury.scarlet.core").value,
  )

// Runtime SPI (RunnableTask, TaskScheduler, ExecutorBackend, Partitioner, ShuffleService)
lazy val `scarlet-runtime` = (project in file("modules/scarlet-runtime"))
  .settings(
    name := "scarlet-runtime",
    commonSettings,
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet.runtime",
    ),
    compileModuleInfo := Def
      .sequential(
        `scarlet-core` / compileModuleInfo,
        jpmsModuleInfo("com.ewoodbury.scarlet.runtime"),
      )
      .value,
  )
  .dependsOn(`scarlet-core`)

// Execution engine (Stage, Task, DAGScheduler, StageBuilder, DistCollection, Executor)
lazy val `scarlet-execution` = (project in file("modules/scarlet-execution"))
  .settings(
    name := "scarlet-execution",
    commonSettings,
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet.execution",
    ),
    // Parquet is not a project dependency. requires static still needs its module-info on the
    // javac module path. Point at the class directory, not a dependsOn.
    jpmsExtraModules := Seq((`scarlet-parquet` / Compile / classDirectory).value),
    compileModuleInfo := Def
      .sequential(
        `scarlet-core` / compileModuleInfo,
        `scarlet-api` / compileModuleInfo,
        `scarlet-runtime` / compileModuleInfo,
        `scarlet-columnar` / compileModuleInfo,
        `scarlet-parquet` / compileModuleInfo,
        jpmsModuleInfo("com.ewoodbury.scarlet.execution"),
      )
      .value,
  )
  .dependsOn(`scarlet-api`, `scarlet-core`, `scarlet-runtime`, `scarlet-columnar`)

// Column batches. No dependency on the logical plan or the row executor.
// ScarletConf is the sum-spill switch. Plan types in core are not referenced here.
lazy val `scarlet-columnar` = (project in file("modules/scarlet-columnar"))
  .settings(
    name := "scarlet-columnar",
    commonSettings,
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet.columnar",
    ),
    compileModuleInfo := Def
      .sequential(
        `scarlet-core` / compileModuleInfo,
        jpmsModuleInfo("com.ewoodbury.scarlet.columnar"),
      )
      .value,
  )
  .dependsOn(`scarlet-core`)

// SQL frontend. scarlet-core and scarlet-api do not depend on the parser.
lazy val `scarlet-sql` = (project in file("modules/scarlet-sql"))
  .settings(
    name := "scarlet-sql",
    commonSettings,
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet.sql",
    ),
    compileModuleInfo := Def
      .sequential(
        `scarlet-api` / compileModuleInfo,
        `scarlet-columnar` / compileModuleInfo,
        jpmsModuleInfo("com.ewoodbury.scarlet.sql"),
      )
      .value,
    libraryDependencies += "com.github.jsqlparser" % "jsqlparser" % "5.3",
  )
  .dependsOn(`scarlet-api`, `scarlet-columnar`)

// File I/O: streaming CSV and NDJSON readers and writers. JDK-only; no new dependency.
// Not part of the umbrella `scarlet` artifact: callers add this module explicitly.
lazy val `scarlet-io` = (project in file("modules/scarlet-io"))
  .settings(
    name := "scarlet-io",
    commonSettings,
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet.io",
    ),
    compileModuleInfo := Def
      .sequential(
        `scarlet-api` / compileModuleInfo,
        jpmsModuleInfo("com.ewoodbury.scarlet.io"),
      )
      .value,
  )
  .dependsOn(`scarlet-api`, `scarlet-core`)

// Optional Parquet I/O (assignment 110): deliberately NOT a dependency of core, api, sql,
// execution, or the umbrella `scarlet` artifact, so the default dependency set stays free of
// Parquet weight. The reader and writer are in-house (Thrift compact protocol over the JDK
// streams); the only third-party dependency is the pure-Java aircompressor Snappy/Zstd codec
// library (no JNI or native libraries).
lazy val `scarlet-parquet` = (project in file("modules/scarlet-parquet"))
  .settings(
    name := "scarlet-parquet",
    commonSettings,
    // Pure-Java Snappy and Zstd page codecs; no JNI or native libraries.
    libraryDependencies += "io.airlift" % "aircompressor" % "2.0.3",
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet.parquet",
    ),
    compileModuleInfo := Def
      .sequential(
        `scarlet-api` / compileModuleInfo,
        jpmsModuleInfo("com.ewoodbury.scarlet.parquet"),
      )
      .value,
  )
  .dependsOn(`scarlet-api`, `scarlet-core`)

// Test module aggregating all tests
lazy val `scarlet-tests` = (project in file("modules/scarlet-tests"))
  .settings(
    name := "scarlet-tests",
    publish / skip := true,
    commonSettings,
    // Scala 3.10.1 reports this used import as unused (a known CheckUnused false positive for
    // named-argument uses). The suppression stays so that report cannot fail -Werror on the
    // 3.10.1 forward check. Silenced for unused imports in this file only; the last matching
    // -Wconf wins, so this follows the E198 error rule.
    scalacOptions += "-Wconf:src=.*TestPhysicalPlan\\.scala&msg=unused import:s",
    libraryDependencies ++= Seq(
      // scala-xml_3 is dropped from resolution (assignment 445: Spark's scala-xml_2.13
      // conflicts with it in scarlet-bench's update via the test->test edge) and fetched
      // as an unmanaged jar below so ScalaTest's runner still finds scala.xml.
      scalatest % Test
        excludeAll (ExclusionRule(organization = "org.scala-lang.modules", name = "scala-xml_3")),
      "org.duckdb" % "duckdb_jdbc" % "2.0.1.0" % Test,
    ),
    Test / unmanagedJars += {
      val jar = baseDirectory.value / "lib" / "scala-xml_3-2.1.0.jar"
      if (!jar.exists()) {
        IO.createDirectory(jar.getParentFile)
        val url = new java.net.URL(
          "https://repo1.maven.org/maven2/org/scala-lang/modules/scala-xml_3/2.1.0/scala-xml_3-2.1.0.jar",
        )
        val in = url.openConnection().getInputStream
        try java.nio.file.Files.copy(in, jar.toPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        finally in.close()
      }
      Attributed.blank(jar)
    },
    // Two forked JVMs. Suites inside a JVM stay sequential: ScarletConf is process-global,
    // and testForkedParallel stays false. parallelExecution only schedules those JVMs.
    // Each JVM gets its own temp directory so the default spill directory does not collide.
    // Each fork is 3 GB. A 2 GB fork ran out of heap on the large suites.
    // Test / fork stays false. The groups below are the subprocesses. runMain stays in the
    // sbt JVM, which is what the bench measures.
    Test / testForkedParallel := false,
    Test / parallelExecution := true,
    Test / javaOptions ++= Seq("-Xmx3g", "-XX:+ExitOnOutOfMemoryError"),
    // The test JVMs are forked (testGrouping shards, and spill forks), so they can load a JUL
    // config that prints WARNING and above. runMain stays in the sbt JVM and uses the default.
    Test / javaOptions += "-Djava.util.logging.config.file=" +
      ((Test / resourceDirectory).value / "logging.properties").getAbsolutePath,
    Test / testGrouping := {
      val suites = (Test / definedTests).value
      val base = (Test / forkOptions).value
      val shardRoot = (Test / target).value / "shards"
      val width = math.max(1, (suites.size + testShardCount - 1) / testShardCount)
      suites
        .grouped(width)
        .zipWithIndex
        .map { case (group, index) =>
          val directory = shardRoot / s"shard-$index"
          IO.createDirectory(directory)
          val options = base.withRunJVMOptions(
            base.runJVMOptions ++ Vector(s"-Djava.io.tmpdir=${directory.getAbsolutePath}"),
          )
          Tests.Group(
            name = s"shard-$index",
            tests = group,
            runPolicy = Tests.SubProcess(options),
          )
        }
        .toSeq
    },
    Test / compile := (Test / compile)
      .dependsOn(
        checkFileLength,
        `scarlet-core` / compileModuleInfo,
        `scarlet-api` / compileModuleInfo,
        `scarlet-runtime` / compileModuleInfo,
        `scarlet-columnar` / compileModuleInfo,
        `scarlet-execution` / compileModuleInfo,
        `scarlet-sql` / compileModuleInfo,
        `scarlet-io` / compileModuleInfo,
        `scarlet-parquet` / compileModuleInfo,
      )
      .value,
  )
  .dependsOn(
    `scarlet-api`,
    `scarlet-execution`,
    `scarlet-runtime`,
    `scarlet-columnar`,
    `scarlet-sql`,
    `scarlet-io`,
    `scarlet-parquet`,
  )


// Perf mains and studies. Not aggregated: `sbt test` must not compile these sources.
// bench.yml and perf.yml compile and run this project explicitly.
lazy val `scarlet-bench` = (project in file("modules/scarlet-bench"))
  .settings(
    name := "scarlet-bench",
    commonSettings,
    libraryDependencies ++= Seq(
      // Assignment 445: Spark 4.x publishes Scala 2.13 artifacts only; keep them Test-scoped
      // so no published module depends on Spark or Trino. scala-xml_3 (ScalaTest XML reporters
      // only) and Spark's scala-xml_2.13 cannot coexist in one sbt configuration, so both
      // cross suffixes are excluded here; the SQL/parquet path uses neither.
      scalatest % Test
        excludeAll (ExclusionRule(organization = "org.scala-lang.modules", name = "scala-xml_3")),
      "org.apache.spark" % "spark-sql_2.13" % "4.0.0" % Test
        exclude ("org.scala-lang", "scala-reflect")
        excludeAll (ExclusionRule(organization = "org.scala-lang.modules", name = "scala-xml")),
      "io.trino" % "trino-jdbc" % "478" % Test,
    ),
    // Spark 4.0.0 needs scala-reflect 2.13.16 at runtime, but a direct scala-reflect
    // dependency in a Scala 3 project makes sbt also resolve scala-reflect at the build's
    // Scala 3.9.0 (which does not exist). Fetch the 2.13.16 jars into lib/ and put them on
    // the Test classpath as unmanaged jars instead. scala-library 2.13.16 must precede
    // Scala 3's repackaged scala-library, or 2.13 reflection fails on missing members.
    Test / unmanagedJars ++= Seq("scala-library", "scala-reflect").map { name =>
      val jar = baseDirectory.value / "lib" / s"$name-2.13.16.jar"
      if (!jar.exists()) {
        IO.createDirectory(jar.getParentFile)
        val url = new java.net.URL(
          s"https://repo1.maven.org/maven2/org/scala-lang/$name/2.13.16/$name-2.13.16.jar",
        )
        val in = url.openConnection().getInputStream
        try java.nio.file.Files.copy(in, jar.toPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
        finally in.close()
      }
      Attributed.blank(jar)
    },
    publish / skip := true,
    // No suites live here. runMain forks so Spark gets its own JVM with the
    // --add-opens Spark 4 needs on JDK 17+ (the sbt JVM cannot be re-opened).
    Test / test := {},
    Test / fork := true,
    Test / javaOptions ++= Seq(
      "-Xmx4g",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    ),
  )
  .dependsOn(`scarlet-tests` % "test->test")

// Umbrella artifact: `"com.ewoodbury" %% "scarlet"` brings in the API, SQL, and execution modules.
// It has no sources of its own; its POM depends on the three modules.
lazy val scarlet = (project in file("modules/scarlet"))
  .settings(
    name := "scarlet",
    commonSettings,
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet",
    ),
  )
  .dependsOn(`scarlet-api`, `scarlet-sql`, `scarlet-execution`)

// Root aggregator
lazy val root = (project in file("."))
  .aggregate(
    scarlet,
    `scarlet-api`,
    `scarlet-core`,
    `scarlet-runtime`,
    `scarlet-execution`,
    `scarlet-columnar`,
    `scarlet-sql`,
    `scarlet-io`,
    `scarlet-parquet`,
    `scarlet-tests`,
  )
  .settings(
    name := "scarlet-root",
    publish / skip := true,
    Compile / sources := Seq.empty,
    Test / sources := Seq.empty,
    Compile / resourceDirectories := Nil,
    Test / resourceDirectories := Nil,
    // Subprojects do the real check. This definition lets `sbt checkFileLength` run here and
    // aggregate.
    checkFileLength := {},
    // The default cap is one forked test group, which would run the shards one after another.
    Global / concurrentRestrictions := Seq(
      Tags.limitAll(java.lang.Runtime.getRuntime.availableProcessors()),
      Tags.limit(Tags.ForkedTestGroup, testShardCount),
      Tags.exclusiveGroup(Tags.Clean),
    ),
  )
