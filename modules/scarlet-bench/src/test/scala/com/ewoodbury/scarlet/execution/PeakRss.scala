package com.ewoodbury.scarlet.execution

import java.lang.management.{ManagementFactory, MemoryType}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters.*
import scala.util.Try

/**
 * Memory columns for [[DuckDbProfile]].
 *
 * `processPeakKb` is this process's `VmHWM`. The kernel never lowers it, so a sample taken after a
 * query is the running process peak, not that query's peak.
 *
 * `queryHeapKb` is the sum of HEAP-pool peak usage since [[resetHeapPeak]], which the profile
 * calls after warmup and before the timed rounds. It is a per-query heap figure, not resident set
 * size.
 *
 * `duckPeakKb` is `VmHWM` of a separate process that runs one DuckDB query. The profile leaves it
 * empty unless `PROFILE_DUCK_PEAK=1`, so a timing pass does not start that process. The cluster
 * harness (`bench/cluster/run.sh`) sets the flag to 1 by default; local runs leave it unset. Spark
 * is reported only when `SPARK_HOME` or `spark-submit` is on the machine.
 */
object PeakRss:

  val columnsHeader: String =
    "query\tscarlet_p50_ms\tduckdb_p50_ms\tratio\thypothesis\tstatus\tcores\t" +
      "gcPct\tallocMb\tgcPauses\tmaxGcMs\tprocessPeakKb\tqueryHeapKb\tduckPeakKb"

  def show(row: DuckDbProfile.Timed): String =
    val tail = s"${row.processPeakKb}\t${row.queryHeapKb}\t${row.duckPeakKb}"
    s"${row.name}\t${row.scarletMs}\t${row.duckMs}\t${row.ratio}\t${row.hypothesis}\t" +
      s"${row.status}\t${row.cores}\t${row.gcPct}\t${row.allocMb}\t${row.gcPauses}\t" +
      s"${row.maxGcMs}\t$tail"

  /** One banner fragment: what the peaks mean, packaged `scarlet-*.jar` sizes, and Spark. */
  def bannerNote(): String =
    s"processPeak=VmHWM queryHeap=pool-peak-since-reset ${jarNote(classPathEntries())} ${sparkNote()}"

  /** Parses the `VmHWM` line of a `/proc/<pid>/status` dump, in KiB. */
  def parse(text: String): Option[Long] =
    text.linesIterator
      .find(_.startsWith("VmHWM:"))
      .flatMap { line =>
        line.split("\\s+").drop(1).headOption.flatMap(_.toLongOption)
      }

  /** Parses `DUCK_PEAK_KB=<n>` from a child process's stdout. */
  def parseReported(text: String): Option[Long] =
    text.linesIterator
      .map(_.trim)
      .collectFirst {
        case line if line.startsWith("DUCK_PEAK_KB=") => line.drop(13).toLongOption
      }
      .flatten

  /** The `VmHWM` of `pid` in KiB, or `None` where `/proc` cannot be read. */
  def peakKb(pid: Long = ProcessHandle.current().pid()): Option[Long] =
    Try(Files.readString(Paths.get(s"/proc/$pid/status"))).toOption.flatMap(parse)

  def processPeakText(): String = peakKb().fold("")(_.toString)

  /** Clears HEAP-pool peaks so the next [[heapPeakKb]] belongs to the following rounds. */
  def resetHeapPeak(): Unit =
    ManagementFactory.getMemoryPoolMXBeans.asScala.foreach { pool =>
      if pool.getType == MemoryType.HEAP then
        try pool.resetPeakUsage()
        catch case _: UnsupportedOperationException => ()
    }

  /** Sum of HEAP-pool peak usage since the last [[resetHeapPeak]], in KiB. */
  def heapPeakKb(): Long =
    val bytes = ManagementFactory.getMemoryPoolMXBeans.asScala.foldLeft(0L) { (total, pool) =>
      if pool.getType != MemoryType.HEAP then total
      else Option(pool.getPeakUsage).fold(total)(usage => total + math.max(0L, usage.getUsed))
    }
    bytes / 1024L

  /**
   * `VmHWM` of one DuckDB query in its own process, or `None` when `PROFILE_DUCK_PEAK` is not `1`
   * or the child fails. `suite` is `tpch` or `click`.
   */
  def duckPeakText(suite: String, sql: String, settings: DuckDbProfile.Settings): String =
    // The user-function lineitem run measures its own DuckDB function; the child JVM for the
    // memory column would run on the benchmark CPUs outside this process and trip the harness.
    if sys.env.get("PROFILE_DUCK_PEAK").forall(_.trim != "1") || settings.query.contains("UF1") then
      ""
    else duckPeakKb(suite, sql, settings).fold("")(_.toString)

  def jarNote(entries: Seq[String]): String =
    val parts = entries.flatMap { entry =>
      val path = Paths.get(entry)
      val name = Option(path.getFileName).map(_.toString).getOrElse("")
      if name.startsWith("scarlet-") && entry.endsWith(".jar") && Files.isRegularFile(path) then
        Some(s"$name=${Files.size(path)}")
      else None
    }
    if parts.isEmpty then "packagedJars=none" else parts.mkString("packagedJars=", ",", "")

  def sparkNote(): String =
    val home = sys.env.get("SPARK_HOME").exists(path => Files.isDirectory(Paths.get(path)))
    val onPath = sys.env
      .get("PATH")
      .toList
      .flatMap(_.split(java.io.File.pathSeparator).toList)
      .exists(dir => Files.isExecutable(Paths.get(dir, "spark-submit")))
    if home || onPath then "spark=present" else "spark=absent"

  /** Child entry. Reads one SQL file, runs it, and prints `DUCK_PEAK_KB`. */
  def main(args: Array[String]): Unit =
    val code = args.lift(0) match
      case Some(file) => runDuck(file)
      case None =>
        System.err.println("usage: PeakRss <sql-file>")
        2
    sys.exit(code)

  private def duckPeakKb(
      suite: String,
      sql: String,
      settings: DuckDbProfile.Settings,
  ): Option[Long] =
    val sqlFile = Files.createTempFile("scarlet-duck-peak", ".sql")
    val launched = Try(prepareLaunch(sqlFile, sql))
    launched match
      case scala.util.Failure(_) =>
        val _ = Files.deleteIfExists(sqlFile)
        None
      case scala.util.Success((command, argFile)) =>
        try
          val started = new ProcessBuilder(command*)
          fillChildEnv(started.environment(), suite, settings)
          started.redirectError(ProcessBuilder.Redirect.INHERIT)
          val running = started.start()
          val finished = running.waitFor(10, TimeUnit.MINUTES)
          if !finished then
            running.destroyForcibly()
            None
          else
            val output = new String(running.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
            if running.exitValue() != 0 then None else parseReported(output)
        catch case _: Exception => None
        finally
          val _ = Files.deleteIfExists(sqlFile)
          val _ = Files.deleteIfExists(argFile)

  /** Java `@argfile`, so a long classpath stays one file instead of one argv string. */
  private def prepareLaunch(sqlFile: Path, sql: String): (Vector[String], Path) =
    Files.writeString(sqlFile, sql)
    val argFile = Files.createTempFile("scarlet-duck-peak", ".args")
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val flags = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.toVector.filter {
      arg =>
        arg.startsWith("-Xmx") || arg.startsWith("-Xms") || arg.contains("UseG1GC") ||
        arg.contains("UseParallelGC") || arg.contains("UseZGC")
    }
    val lines = flags ++ Vector(
      "-cp",
      System.getProperty("java.class.path"),
      "com.ewoodbury.scarlet.execution.PeakRss",
      sqlFile.toAbsolutePath.toString,
    )
    Files.writeString(argFile, lines.map(quoteArg).mkString("\n") + "\n")
    (Vector(java, "@" + argFile.toAbsolutePath.toString), argFile)

  private def quoteArg(arg: String): String =
    "\"" + arg.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

  private def fillChildEnv(
      env: java.util.Map[String, String],
      suite: String,
      settings: DuckDbProfile.Settings,
  ): Unit =
    env.put("PROFILE_PART", suite)
    env.put("PROFILE_DIR", settings.dir.toAbsolutePath.toString)
    env.put("PROFILE_SF", settings.scale.toString)
    env.put("PROFILE_THREADS", settings.threads.toString)
    env.put("PROFILE_WARMUP", settings.warmup.toString)
    env.put("PROFILE_ROUNDS", settings.rounds.toString)
    env.put("PROFILE_HITS", settings.hits.toString)
    sys.env.get("PROFILE_HITS_PATH").foreach(path => env.put("PROFILE_HITS_PATH", path))
    val _ = env.remove("PROFILE_DUCK_PEAK")

  private def classPathEntries(): Seq[String] =
    System.getProperty("java.class.path", "").split(java.io.File.pathSeparator).toSeq

  private def runDuck(file: String): Int =
    Try {
      val sql = Files.readString(Paths.get(file))
      Class.forName("org.duckdb.DuckDBDriver")
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val threads = math.max(1, math.min(envInt("PROFILE_THREADS", 1), 256))
        execute(connection, s"SET threads TO $threads")
        execute(connection, "SET enable_progress_bar = false")
        if !loadViews(connection) then 1
        else
          val repeats = envInt("PROFILE_WARMUP", 2) + math.max(1, envInt("PROFILE_ROUNDS", 5))
          (0 until repeats).foreach(_ => drain(connection, sql))
          println(s"DUCK_PEAK_KB=${peakKb().fold("")(_.toString)}")
          0
      finally connection.close()
    }.fold(
      err => {
        System.err.println(String.valueOf(err))
        1
      },
      identity,
    )

  private def loadViews(connection: Connection): Boolean =
    sys.env.getOrElse("PROFILE_PART", "") match
      case "tpch" =>
        val root = Paths.get(sys.env.getOrElse("PROFILE_DIR", "."))
        val scale = sys.env.getOrElse("PROFILE_SF", "1.0")
        val dir = root.resolve("tpch-sf-" + scale)
        tpchTables.foreach { name =>
          val path = dir.resolve(s"$name.parquet").toAbsolutePath
          execute(
            connection,
            s"CREATE VIEW $name AS SELECT * FROM read_parquet('${sqlPath(path)}')",
          )
        }
        true
      case "click" =>
        hitsPath() match
          case Some(path) =>
            execute(
              connection,
              "CREATE VIEW hits AS SELECT * FROM read_parquet('" + sqlPath(path.toAbsolutePath) +
                "')",
            )
            true
          case None =>
            System.err.println("PROFILE_HITS_PATH is unset; not measuring DuckDB peak")
            false
      case other =>
        System.err.println(s"PROFILE_PART $other is not tpch or click")
        false

  private def hitsPath(): Option[Path] =
    sys.env.get("PROFILE_HITS_PATH").map(_.trim).filter(_.nonEmpty).map(Paths.get(_))

  private def drain(connection: Connection, sql: String): Unit =
    val statement = connection.createStatement()
    try
      val rs = statement.executeQuery(sql)
      try
        val _ = Iterator.continually(rs.next()).takeWhile(identity).take(100000).size
      finally rs.close()
    finally statement.close()

  private def execute(connection: Connection, sql: String): Unit =
    val statement = connection.createStatement()
    try
      val _ = statement.execute(sql)
    finally statement.close()

  private def sqlPath(path: Path): String = path.toString.replace("'", "''")

  private def envInt(name: String, default: Int): Int =
    sys.env.get(name).flatMap(_.toIntOption).getOrElse(default)

  private val tpchTables: Vector[String] = Vector(
    "customer",
    "lineitem",
    "nation",
    "orders",
    "part",
    "partsupp",
    "region",
    "supplier",
  )
