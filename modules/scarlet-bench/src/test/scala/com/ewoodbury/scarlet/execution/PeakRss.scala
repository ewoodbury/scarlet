package com.ewoodbury.scarlet.execution

import java.lang.management.{ManagementFactory, MemoryType}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.locks.LockSupport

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
 * `queryPoolKb` is the peak of Scarlet's query memory pool (`MemoryPool.shared.usedBytes`) sampled
 * while the timed rounds run. It is a per-query figure from the process that ran the query.
 *
 * `duckPeakKb` is `VmHWM` of a separate process that runs one DuckDB query. The profile leaves it
 * empty unless `PROFILE_DUCK_PEAK=1`, so a timing pass does not start that process. The cluster
 * harness (`bench/cluster/run.sh`) sets the flag to 1 by default; local runs leave it unset. Spark
 * is reported only when `SPARK_HOME` or `spark-submit` is on the machine.
 *
 * With `PROFILE_FRESH_PEAK=1`, `processPeakKb` and `queryHeapKb` for a query come from a fresh
 * `DuckDbProfile` process that ran only that query, so `processPeakKb` is that query's own
 * `VmHWM`, not the running process peak. The fresh child runs no DuckDB peak child of its own.
 */
object PeakRss:

  val columnsHeader: String =
    "query\tscarlet_p50_ms\tduckdb_p50_ms\tratio\thypothesis\tstatus\tcores\t" +
      "gcPct\tallocMb\tgcPauses\tmaxGcMs\tprocessPeakKb\tqueryHeapKb\tduckPeakKb\tqueryPoolKb"

  def show(row: DuckDbProfile.Timed): String =
    val tail =
      s"${row.processPeakKb}\t${row.queryHeapKb}\t${row.duckPeakKb}\t${row.queryPoolKb}"
    s"${row.name}\t${row.scarletMs}\t${row.duckMs}\t${row.ratio}\t${row.hypothesis}\t" +
      s"${row.status}\t${row.cores}\t${row.gcPct}\t${row.allocMb}\t${row.gcPauses}\t" +
      s"${row.maxGcMs}\t$tail"

  /** One banner fragment: what the peaks mean, packaged `scarlet-*.jar` sizes, and Spark. */
  def bannerNote(): String =
    s"processPeak=VmHWM${
        if freshPeakWanted("tpch") then "-fresh-process" else ""
      } queryHeap=heap-pool-peak-since-reset queryPool=Scarlet-pool-peak " +
      s"${jarNote(classPathEntries())} ${sparkNote()}"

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

  /** Parses the `SCARLET_PEAK_KB` and `SCARLET_HEAP_KB` lines of a fresh-process child. */
  def parseFreshReported(text: String): Option[(Long, Long)] =
    val lines = text.linesIterator.map(_.trim).toVector
    def value(prefix: String): Option[Long] =
      lines.collectFirst {
        case line if line.startsWith(prefix) => line.drop(prefix.length).toLongOption
      }.flatten
    for
      peak <- value("SCARLET_PEAK_KB=")
      heap <- value("SCARLET_HEAP_KB=")
    yield (peak, heap)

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
   * Samples Scarlet's query memory pool while timed rounds run. Sampling stays off the engine hot
   * path; one parked daemon thread looks every 2 ms.
   */
  final class PoolPeak:
    private val peak = new AtomicLong(0L)
    private val stopped = new AtomicBoolean(false)
    private val sampler = new Thread(
      () =>
        while !stopped.get() do
          raise(peak, MemoryPool.shared.usedBytes)
          LockSupport.parkNanos(2000000L),
      "scarlet-pool-peak",
    )

    def start(): Unit =
      raise(peak, MemoryPool.shared.usedBytes)
      sampler.setDaemon(true)
      sampler.start()

    def stop(): Unit =
      if stopped.compareAndSet(false, true) then
        try sampler.join(200L)
        catch
          case _: InterruptedException => Thread.currentThread().interrupt()

    def peakKb(): Long =
      raise(peak, MemoryPool.shared.usedBytes)
      peak.get() / 1024L

  private def raise(cell: AtomicLong, value: Long): Unit =
    val _ = cell.accumulateAndGet(value, (seen, next) => math.max(seen, next))

  /**
   * `VmHWM` of one DuckDB query in its own process, or `None` when `PROFILE_DUCK_PEAK` is not `1`
   * or the child fails. `suite` is `tpch` or `click`.
   */
  def duckPeakText(suite: String, sql: String, settings: DuckDbProfile.Settings): String =
    // The user-function lineitem run measures its own DuckDB function; the child JVM for the
    // memory column would run on the benchmark CPUs outside this process and trip the harness.
    if sys.env.get("PROFILE_DUCK_PEAK").forall(_.trim != "1") || settings.query.contains("UF") then
      ""
    else duckPeakKb(suite, sql, settings).fold("")(_.toString)

  /** True when a fresh process per query should supply the Scarlet peak columns. */
  def freshPeakWanted(suite: String): Boolean =
    suite != "embedded" &&
      sys.env.get("PROFILE_FRESH_PEAK").exists(_.trim == "1") &&
      sys.env.get("PROFILE_FRESH_CHILD").forall(_.trim != "1")

  /**
   * `(VmHWM, heap-peak)` KiB for one query from a fresh `DuckDbProfile` process that ran only that
   * query, or `None` when the child fails. `suite` is `tpch` or `click`.
   */
  def scarletFreshPeak(
      suite: String,
      queryName: String,
      settings: DuckDbProfile.Settings,
  ): Option[(Long, Long)] =
    if !freshPeakWanted(suite) then None
    else
      Try(
        runChild(
          launchArgFile("com.ewoodbury.scarlet.execution.DuckDbProfile", Vector.empty),
          env => fillScarletChildEnv(env, suite, queryName, settings),
        ),
      ).toOption.flatten.flatMap(parseFreshReported)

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
    val output =
      Try {
        Files.writeString(sqlFile, sql)
        runChild(
          launchArgFile(
            "com.ewoodbury.scarlet.execution.PeakRss",
            Vector(sqlFile.toAbsolutePath.toString),
          ),
          env => fillChildEnv(env, suite, settings),
        )
      }.toOption.flatten
    val _ = Files.deleteIfExists(sqlFile)
    output.flatMap(parseReported)

  /** Runs a child JVM from an `@argfile` launch, returning its stdout, or `None` on failure. */
  private def runChild(
      launched: (Vector[String], Path),
      fillEnv: java.util.Map[String, String] => Unit,
  ): Option[String] =
    val (command, argFile) = launched
    try
      val started = new ProcessBuilder(command*)
      fillEnv(started.environment())
      started.redirectError(ProcessBuilder.Redirect.INHERIT)
      val running = started.start()
      if !running.waitFor(10, TimeUnit.MINUTES) then
        running.destroyForcibly()
        None
      else if running.exitValue() != 0 then None
      else Some(new String(running.getInputStream.readAllBytes(), StandardCharsets.UTF_8))
    catch case _: Exception => None
    finally
      val _ = Files.deleteIfExists(argFile)

  /** Java `@argfile`, so a long classpath stays one file instead of one argv string. */
  private def launchArgFile(mainClass: String, args: Seq[String]): (Vector[String], Path) =
    val argFile = Files.createTempFile("scarlet-duck-peak", ".args")
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val flags = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.toVector.filter {
      arg =>
        arg.startsWith("-Xmx") || arg.startsWith("-Xms") || arg.contains("UseG1GC") ||
        arg.contains("UseParallelGC") || arg.contains("UseZGC")
    }
    val lines = flags ++ Vector("-cp", System.getProperty("java.class.path"), mainClass) ++ args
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

  /** `fillChildEnv` plus the single-query fresh-child flags for `DuckDbProfile`. */
  private def fillScarletChildEnv(
      env: java.util.Map[String, String],
      suite: String,
      queryName: String,
      settings: DuckDbProfile.Settings,
  ): Unit =
    fillChildEnv(env, suite, settings)
    env.put("PROFILE_QUERY", queryName)
    env.put("PROFILE_FRESH_CHILD", "1")
    val _ = env.remove("PROFILE_FRESH_PEAK")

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
      case "tpcds" =>
        val root = Paths.get(sys.env.getOrElse("PROFILE_DIR", "."))
        TpcdsPart.tables.foreach { name =>
          val path = TpcdsPart.file(root, sys.env.getOrElse("PROFILE_SF", "1.0"), name)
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
        System.err.println(s"PROFILE_PART $other is not tpch, tpcds or click")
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
