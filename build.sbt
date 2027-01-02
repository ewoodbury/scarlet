ThisBuild / organization := "com.ewoodbury"
// Latest stable Scala 3.9 LTS on Maven Central (3.9.1 is only an RC).
// A 3.10 compiler can read this TASTy; a 3.9 compiler cannot read 3.10 TASTy.
ThisBuild / scalaVersion := "3.9.0"
// 3.10.1 is not a published floor. It is listed so `++3.10.1` is a real switch.
// Without this, sbt falls back to 3.9.0 and the forward check compiles nothing new.
ThisBuild / crossScalaVersions := Seq("3.9.0", "3.10.1")
ThisBuild / version := "0.1.0-SNAPSHOT"
// Binary-compatibility baseline for MiMa (assignment 1235): the full commit SHA
// of main the current public API is checked against. Bump only when refreshing
// the baseline, with scripts/check-binary-compatibility.sh --force, as
// described in docs/BINARY-COMPATIBILITY.md. Never point it at a tag or a
// remote artifact: the baseline is always rebuilt locally from this SHA.
val mimaBaselineCommit = "54cd44a0bfe259be4c88b53c65a3539f1c834b03"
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

// CI runs scarlet-tests on several machines. SCARLET_TEST_PART=2/3 runs every third suite, starting
// with the second. Unset runs them all, as on a laptop.
val testPart: Option[(Int, Int)] = sys.env.get("SCARLET_TEST_PART").filter(_.nonEmpty).map { text =>
  text.split('/').map(_.trim.toInt) match {
    case Array(part, parts) if 1 <= part && part <= parts => (part, parts)
    case _ => sys.error(s"SCARLET_TEST_PART must look like 2/3, found $text")
  }
}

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
  // Emit JDK 17 bytecode for the Java sources too. The Scala compiler
  // already gets -release:17 above; without this, a Java source such
  // as DatasetHook compiles at the build JDK level and a JDK 17
  // consumer cannot load it.
  Compile / javacOptions ++= Seq("--release", "17"),
  Test / javacOptions ++= Seq("--release", "17"),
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

// Binary compatibility (assignment 1235). MiMa compares each published module
// against a baseline JAR built from mimaBaselineCommit. The baseline is built
// locally by scripts/check-binary-compatibility.sh; nothing is fetched from a
// repository, and both sides carry version 0.1.0-SNAPSHOT, so the baseline JARs
// are keyed by commit, not by version. Applied only to the published projects;
// scarlet-tests, scarlet-bench and scarlet-crossengine are publish / skip.
lazy val mimaSettings = Seq(
  mimaCheckDirection := "backward",
  mimaFailOnProblem := true,
  // Previous class files are local baseline JARs, not published artifacts.
  mimaFailOnNoPrevious := false,
  mimaPreviousClassfiles := {
    val moduleId = organization.value %% name.value % version.value
    val jarName =
      s"${name.value}_${CrossVersion.binaryScalaVersion(scalaVersion.value)}-${version.value}.jar"
    val jar = (ThisBuild / baseDirectory).value / "target" / "mima-baseline" / mimaBaselineCommit / jarName
    if (!jar.exists())
      sys.error(
        s"MiMa baseline JAR missing: ${jar.getPath}\n" +
          "Build it first: ./scripts/check-binary-compatibility.sh",
      )
    Map(moduleId -> jar)
  },
  // Depend on the compile so a fresh `sbt mimaReportBinaryIssues` checks the
  // current sources, not a stale class directory.
  mimaReportBinaryIssues := (mimaReportBinaryIssues dependsOn Compile / compile).value,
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
    mimaSettings,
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
    mimaSettings,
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
    mimaSettings,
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
    mimaSettings,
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
    mimaSettings,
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
    mimaSettings,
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
    // The parser's POM lists its GPL benchmark harness as a compile dependency. No class uses it.
    libraryDependencies += ("com.github.jsqlparser" % "jsqlparser" % "5.3")
      .exclude("org.openjdk.jmh", "jmh-core"),
  )
  .dependsOn(`scarlet-api`, `scarlet-columnar`)

// File I/O: streaming CSV and NDJSON readers and writers. JDK-only; no new dependency.
// Not part of the umbrella `scarlet` artifact: callers add this module explicitly.
lazy val `scarlet-io` = (project in file("modules/scarlet-io"))
  .settings(
    name := "scarlet-io",
    commonSettings,
    mimaSettings,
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
    mimaSettings,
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

// Optional Arrow IPC I/O (assignment 1634): deliberately NOT a dependency of core, api, sql,
// execution, or the umbrella `scarlet` artifact. Hand-parsed FlatBuffers over the JDK streams;
// no arrow-java and no new dependency.
lazy val `scarlet-arrow` = (project in file("modules/scarlet-arrow"))
  .settings(
    name := "scarlet-arrow",
    commonSettings,
    mimaSettings,
    Compile / packageBin / packageOptions += Package.ManifestAttributes(
      "Automatic-Module-Name" -> "com.ewoodbury.scarlet.arrow",
    ),
    compileModuleInfo := Def
      .sequential(
        `scarlet-api` / compileModuleInfo,
        jpmsModuleInfo("com.ewoodbury.scarlet.arrow"),
      )
      .value,
    libraryDependencies += scalatest % Test,
    Test / fork := true,
    Test / javaOptions ++= Seq("-Xmx2g"),
  )
  .dependsOn(`scarlet-api`, `scarlet-core`, `scarlet-execution` % Test)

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
      scalatest % Test,
      "org.scalacheck" %% "scalacheck" % "1.20.0" % Test,
      "org.duckdb" % "duckdb_jdbc" % "2.0.1.0" % Test,
      // Reads the compiled classes in `TestCompiledLoops`.
      "org.ow2.asm" % "asm-analysis" % "9.7" % Test,
    ),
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
      val all = (Test / definedTests).value.sortBy(_.name)
      val suites = testPart.fold(all) { case (part, parts) =>
        all.zipWithIndex.collect { case (suite, at) if at % parts == part - 1 => suite }
      }
      // CI compares these lists, so that no suite is left out or runs twice.
      testPart.foreach { case (part, _) =>
        val lists = (ThisBuild / baseDirectory).value / "target" / "test-parts"
        IO.writeLines(lists / "all.txt", all.map(_.name))
        IO.writeLines(lists / s"part-$part.txt", suites.map(_.name))
      }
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
    `scarlet-arrow`,
  )


// Perf mains and studies. Not aggregated: `sbt test` must not compile these sources.
// bench.yml and perf.yml compile and run this project explicitly.
lazy val `scarlet-bench` = (project in file("modules/scarlet-bench"))
  .settings(
    name := "scarlet-bench",
    commonSettings,
    libraryDependencies ++= Seq(scalatest % Test),
    publish / skip := true,
    // No suites live here; runMain stays in the sbt JVM, matching scarlet-tests.
    Test / test := {},
    Test / fork := false,
  )
  .dependsOn(`scarlet-tests` % "test->test")

// Spark/Trino TPC-H cross-engine harness (assignment 445/462). Not aggregated and not
// depended on by anything: `sbt test` never resolves or compiles it. Java-only with the
// Scala 2.13 version pinned, so Spark 4's 2.13 artifacts resolve in the normal way and
// no jar is downloaded by hand. Run explicitly:
// `sbt "scarlet-crossengine/Test/runMain com.ewoodbury.scarlet.execution.CrossEngineTpchProfile"`.
lazy val `scarlet-crossengine` = (project in file("modules/scarlet-crossengine"))
  .settings(
    name := "scarlet-crossengine",
    // No Scala sources: the version only feeds build-plugin resolution. Spark's 2.13.16
    // scala-library arrives transitively from spark-sql_2.13.
    scalaVersion := "3.9.0",
    crossPaths := false,
    autoScalaLibrary := false,
    // Emit JDK 17 bytecode so the Spark child JVM (which prefers JDK 17) can load it.
    Test / javacOptions ++= Seq("--release", "17"),
    publish / skip := true,
    libraryDependencies ++= Seq(
      "org.apache.spark" % "spark-sql_2.13" % "4.0.0" % Test,
      "org.duckdb" % "duckdb_jdbc" % "2.0.1.0" % Test,
      "io.trino" % "trino-jdbc" % "478" % Test,
    ),
    // No suites live here; runMain stays in the sbt JVM.
    Test / test := {},
    Test / fork := false,
  )

// Umbrella artifact: `"com.ewoodbury" %% "scarlet"` brings in the API, SQL, and execution modules.
// It has no sources of its own; its POM depends on the three modules.
lazy val scarlet = (project in file("modules/scarlet"))
  .settings(
    name := "scarlet",
    commonSettings,
    mimaSettings,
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
