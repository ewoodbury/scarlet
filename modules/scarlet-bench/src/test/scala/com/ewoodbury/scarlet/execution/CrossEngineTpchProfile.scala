package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}
import java.time.LocalDate

import scala.jdk.CollectionConverters.*
import scala.util.Try

import org.apache.spark.sql.SparkSession

/**
 * Assignment 445. Times Apache Spark local mode and Trino against the same TPC-H SF1 Parquet files
 * `DuckDbProfile` uses, with DuckDB as the correctness oracle. Query text comes from DuckDB
 * `tpch_queries()`, exactly as `DuckDbProfile` reads it, so every engine runs identical SQL. The
 * Parquet files are never regenerated or rewritten here.
 *
 * Spark runs embedded (`local[SPARK_THREADS]`, default 8) over temp views built from the Parquet
 * files. Trino runs over JDBC when `TRINO_JDBC_URL` is set (external tables must be pre-registered
 * in the Trino catalog; see the Results record for the one-command startup); without it every
 * query reports `unsupported`. Scarlet/DuckDB columns come from a separate `DuckDbProfile` run;
 * this harness prints Spark/Trino columns keyed by query name.
 *
 * Run: `sbt "scarlet-bench/Test/runMain com.ewoodbury.scarlet.execution.CrossEngineTpchProfile"`
 * with `PROFILE_DIR` set to the directory holding the `tpch-sf-1.0` parquet files (as
 * `DuckDbProfile` uses).
 */
object CrossEngineTpchProfile:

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

  final case class Settings(
      threads: Int,
      sparkThreads: Int,
      warmup: Int,
      rounds: Int,
      dir: Path,
      trinoUrl: Option[String],
  )

  final case class NamedSql(name: String, sql: String)

  final case class EngineResult(name: String, p50Ms: Double, status: String)

  def main(args: Array[String]): Unit =
    val settings = readSettings()
    val dir = settings.dir.resolve("tpch-sf-1.0")
    if !Files.exists(dir.resolve("lineitem.parquet")) then
      System.err.println(s"missing TPC-H Parquet files in $dir; run DuckDbProfile first")
      sys.exit(2)
    if sys.env.get("CROSS_ENGINE_SPARK_CHILD").contains("1") then
      val (queries, oracle) = duckQueries(settings)
      val results = runSpark(settings, dir, queries, oracle)
      writeSparkResults(sys.env.getOrElse("CROSS_ENGINE_SPARK_OUT", "spark-results.tsv"), results)
    else
      val (queries, oracle) = duckQueries(settings)
      val sparkResults = runSparkInChildJvm(settings, queries)
      if settings.trinoUrl.isEmpty then println("trino: skipped (TRINO_JDBC_URL not set)")
      val trinoResults = runTrino(settings, queries, oracle)
      printTable(queries, sparkResults, trinoResults)

  /**
   * Spark 4 needs `--add-opens` that the (unforked) sbt JVM cannot gain, so the Spark comparison
   * runs in a child `java` process with the same classpath; results come back through a TSV file.
   * `Test / fork` stays false, so `DuckDbProfile` is unaffected.
   */
  private def runSparkInChildJvm(
      settings: Settings,
      queries: Vector[NamedSql],
  ): Vector[EngineResult] =
    val outFile = settings.dir.resolve("spark-results.tsv").toAbsolutePath
    val javaBin = childJavaBinary
    val addOpens = Vector(
      "java.base/java.lang",
      "java.base/java.lang.invoke",
      "java.base/java.lang.reflect",
      "java.base/java.io",
      "java.base/java.net",
      "java.base/java.nio",
      "java.base/java.util",
      "java.base/java.util.concurrent",
      "java.base/java.security.auth",
      "java.base/sun.nio.ch",
      "java.base/sun.nio.cs",
      "java.base/sun.security.action",
      "java.base/sun.util.calendar",
    ).map(module => s"--add-opens=$module=ALL-UNNAMED")
    val command = Vector(javaBin, "-Xmx4g") ++ addOpens ++ Vector(
      "-cp",
      childClasspath,
      "com.ewoodbury.scarlet.execution.CrossEngineTpchProfile",
    )
    val processBuilder = new ProcessBuilder(command.asJava)
    processBuilder.environment().put("CROSS_ENGINE_SPARK_CHILD", "1")
    processBuilder.environment().put("CROSS_ENGINE_SPARK_OUT", outFile.toString)
    processBuilder.inheritIO()
    val exitCode = processBuilder.start().waitFor()
    if exitCode != 0 then
      queries.map(query =>
        EngineResult(query.name, Double.NaN, s"mismatch spark child JVM exit $exitCode"),
      )
    else readSparkResults(outFile, queries)

  /**
   * `java.class.path` under sbt holds only the launcher jar, so rebuild the classpath from the
   * URLClassLoader chain that loaded this class.
   */
  private def childClasspath: String =
    def urlsOf(loader: ClassLoader): Vector[String] =
      if loader == null then Vector.empty
      else
        loader match
          case urlLoader: java.net.URLClassLoader =>
            urlLoader.getURLs.toVector.map(_.getPath) ++ urlsOf(loader.getParent)
          case _ => urlsOf(loader.getParent)
    urlsOf(Thread.currentThread().getContextClassLoader).distinct
      .mkString(java.io.File.pathSeparator)

  /**
   * Prefer a JDK 17 `java` when one is discoverable: Hadoop's `UserGroupInformation` calls
   * `Subject.getSubject()`, which JDK 24+ rejects, so Spark 4 cannot start on the sbt JVM's JDK.
   * Falls back to the current JVM's `java`.
   */
  private def childJavaBinary: String =
    def candidate(home: String): Option[String] =
      val bin = Paths.get(home, "bin", "java")
      if Files.isExecutable(bin) then Some(bin.toString) else None
    sys.env
      .get("CROSS_ENGINE_JAVA_HOME")
      .flatMap(candidate)
      .orElse {
        scala.util
          .Try(
            new ProcessBuilder("/usr/libexec/java_home", "-v", "17")
              .start()
              .inputReader()
              .readLine(),
          )
          .toOption
          .flatMap(candidate)
      }
      .getOrElse(Paths.get(System.getProperty("java.home"), "bin", "java").toString)

  private def writeSparkResults(path: String, results: Vector[EngineResult]): Unit =
    val lines = results.map(result =>
      s"${result.name}\t${java.lang.String.valueOf(result.p50Ms)}\t${result.status}",
    )
    Files.write(Paths.get(path), lines.asJava, java.nio.charset.StandardCharsets.UTF_8)

  private def readSparkResults(path: Path, queries: Vector[NamedSql]): Vector[EngineResult] =
    val parsed: Map[String, EngineResult] =
      scala.util
        .Try(Files.readAllLines(path, java.nio.charset.StandardCharsets.UTF_8))
        .toOption
        .map(_.asScala.toVector)
        .getOrElse(Vector.empty[String])
        .flatMap { line =>
          line.split("\t", -1).toVector match
            case Vector(name, ms, status) =>
              scala.util
                .Try(ms.toDouble)
                .toOption
                .map(_ => EngineResult(name, ms.toDouble, status))
            case _ => None
        }
        .map(result => result.name -> result)
        .toMap
    queries.map(query =>
      parsed.getOrElse(
        query.name,
        EngineResult(query.name, Double.NaN, "unsupported spark child output"),
      ),
    )

  private def readSettings(): Settings =
    def envInt(name: String, default: Int): Int =
      sys.env.get(name).flatMap(value => scala.util.Try(value.toInt).toOption).getOrElse(default)
    Settings(
      threads = envInt("PROFILE_THREADS", 8),
      sparkThreads = envInt("SPARK_THREADS", 8),
      warmup = envInt("PROFILE_WARMUP", 1),
      rounds = envInt("PROFILE_ROUNDS", 3),
      dir = Paths.get(sys.env.getOrElse("PROFILE_DIR", "target/profile")),
      trinoUrl = sys.env.get("TRINO_JDBC_URL").filter(_.trim.nonEmpty),
    )

  private def duckConnection(): Connection =
    Class.forName("org.duckdb.DuckDBDriver")
    DriverManager.getConnection("jdbc:duckdb:")

  private def execute(connection: Connection, sql: String): Unit =
    val statement = connection.createStatement()
    try statement.execute(sql)
    finally statement.close()

  private def duckQueries(
      settings: Settings,
  ): (Vector[NamedSql], Map[String, Try[Vector[Vector[String]]]]) =
    val connection = duckConnection()
    try
      execute(connection, "INSTALL tpch")
      execute(connection, "LOAD tpch")
      val dir = settings.dir.resolve("tpch-sf-1.0")
      tpchTables.foreach { name =>
        execute(connection, s"DROP TABLE IF EXISTS $name")
        execute(connection, s"DROP VIEW IF EXISTS $name")
        val path = dir.resolve(s"$name.parquet").toAbsolutePath
        execute(connection, s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")
      }
      val queries = duckRows(
        connection,
        "SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr",
      ).map { row =>
        NamedSql(s"Q${row.lift(0).getOrElse("?")}", row.lift(1).getOrElse(""))
      }
      // DuckDB in-memory databases are per-connection, so the oracle must run on the
      // same connection that created the Parquet views.
      val oracle = queries.map { query =>
        query.name -> runJdbc(connection, query.sql)
      }.toMap
      (queries, oracle)
    finally connection.close()

  private def duckRows(connection: Connection, sql: String): Vector[Vector[String]] =
    val statement = connection.createStatement()
    try
      val result = statement.executeQuery(sql)
      def loop(acc: Vector[Vector[String]]): Vector[Vector[String]] =
        if result.next() then
          loop(
            acc :+ Vector.tabulate(result.getMetaData.getColumnCount)(index =>
              jdbcText(result.getObject(index + 1)),
            ),
          )
        else acc
      loop(Vector.empty)
    finally statement.close()

  private def jdbcText(value: Object): String =
    Option(value) match
      case None => "null"
      case Some(decimal: java.math.BigDecimal) => decimal.toPlainString
      case Some(date: java.sql.Date) => LocalDate.ofEpochDay(date.getTime / 86400000L).toString
      case Some(timestamp: java.sql.Timestamp) => timestamp.toString
      case Some(other) => java.lang.String.valueOf(other)

  private def runJdbc(connection: Connection, sql: String): Try[Vector[Vector[String]]] =
    Try(duckRows(connection, sql))

  private def runSpark(
      settings: Settings,
      dir: Path,
      queries: Vector[NamedSql],
      oracle: Map[String, Try[Vector[Vector[String]]]],
  ): Vector[EngineResult] =
    val spark = SparkSession
      .builder()
      .master(s"local[${settings.sparkThreads}]")
      .appName("scarlet-445-cross-engine-tpch")
      .config("spark.ui.enabled", "false")
      .config("spark.hadoop.hadoop.security.authentication", "simple")
      .getOrCreate()
    try
      val start = System.nanoTime()
      tpchTables.foreach { name =>
        spark.read
          .parquet(dir.resolve(s"$name.parquet").toString)
          .createOrReplaceTempView(name)
      }
      println(s"spark setupMs=${(System.nanoTime() - start) / 1000000L}")
      queries.map { query =>
        Try {
          val timed = timeRounds(settings, () => spark.sql(query.sql).collect().toVector)
          EngineResult(
            query.name,
            timed._1,
            statusOf(Try(sparkRows(timed._2)), oracle.get(query.name)),
          )
        }.recover { case error =>
          EngineResult(
            query.name,
            Double.NaN,
            s"mismatch ${error.getClass.getSimpleName}: ${Option(error.getMessage).getOrElse("")}",
          )
        }.get
      }
    finally spark.stop()

  private def sparkRows(rows: Vector[org.apache.spark.sql.Row]): Vector[Vector[String]] =
    rows.map(row => Vector.tabulate(row.length)(index => sparkText(row.getAs[Object](index))))

  private def sparkText(value: Object): String =
    Option(value) match
      case None => "null"
      case Some(decimal: java.math.BigDecimal) => decimal.toPlainString
      case Some(decimal: BigDecimal) => decimal.bigDecimal.toPlainString
      case Some(date: java.sql.Date) => LocalDate.ofEpochDay(date.getTime / 86400000L).toString
      case Some(timestamp: java.sql.Timestamp) => timestamp.toString
      case Some(_: Array[Byte]) => "binary"
      case Some(other) => java.lang.String.valueOf(other)

  private def runTrino(
      settings: Settings,
      queries: Vector[NamedSql],
      oracle: Map[String, Try[Vector[Vector[String]]]],
  ): Vector[EngineResult] =
    settings.trinoUrl match
      case None =>
        queries.map(query =>
          EngineResult(query.name, Double.NaN, "skipped (TRINO_JDBC_URL not set)"),
        )
      case Some(url) =>
        Try {
          Class.forName("io.trino.jdbc.TrinoDriver")
          DriverManager.getConnection(url, "sa", "")
        } match
          case scala.util.Failure(error) =>
            println(s"trino: unavailable (${error.getClass.getSimpleName})")
            queries.map(query =>
              EngineResult(query.name, Double.NaN, "skipped (trino unavailable)"),
            )
          case scala.util.Success(connection) =>
            try
              queries.map { query =>
                Try {
                  val timed = timeRounds(settings, () => duckRows(connection, query.sql))
                  EngineResult(
                    query.name,
                    timed._1,
                    statusOf(Try(timed._2), oracle.get(query.name)),
                  )
                }.recover { case error =>
                  EngineResult(
                    query.name,
                    Double.NaN,
                    s"mismatch ${error.getClass.getSimpleName}: ${Option(error.getMessage).getOrElse("")}",
                  )
                }.get
              }
            finally connection.close()

  private def timeRounds[A](settings: Settings, run: () => A): (Double, A) =
    def warmup(remaining: Int): Unit =
      if remaining > 0 then
        run()
        warmup(remaining - 1)
    warmup(settings.warmup)
    def rounds(remaining: Int, acc: Vector[Long], last: A): (Vector[Long], A) =
      if remaining <= 0 then (acc, last)
      else
        val start = System.nanoTime()
        val next = run()
        rounds(remaining - 1, acc :+ (System.nanoTime() - start) / 1000000L, next)
    val (samples, last) = rounds(settings.rounds, Vector.empty, run())
    val sorted = samples.sorted
    (sorted.drop(sorted.length / 2).headOption.getOrElse(0L).toDouble, last)

  /**
   * Decimal cells are normalized to the coarsest fractional scale seen in either result for that
   * column: DuckDB renders `avg` at full double precision while Spark returns a decimal at scale
   * 6, so both sides are rounded half-up to the coarser scale before comparing. Integer and
   * non-numeric cells compare as strings.
   */
  private def decimalScale(cell: String): Option[Int] =
    if cell.matches("-?\\d+\\.\\d+") then Some(cell.length - cell.indexOf('.') - 1) else None

  private def normalizeDecimal(cell: String, scale: Int): String =
    scala.util
      .Try(new java.math.BigDecimal(cell).setScale(scale, java.math.RoundingMode.HALF_UP))
      .toOption
      .map(_.toPlainString)
      .getOrElse(cell)

  private def statusOf(
      actual: Try[Vector[Vector[String]]],
      expected: Option[Try[Vector[Vector[String]]]],
  ): String =
    (actual, expected) match
      case (scala.util.Success(rows), Some(scala.util.Success(reference))) =>
        val width =
          rows.headOption.map(_.length).orElse(reference.headOption.map(_.length)).getOrElse(0)
        val columnScales: Vector[Int] = (0 until width).toVector.map { column =>
          (rows ++ reference)
            .flatMap(row => row.lift(column).flatMap(decimalScale))
            .minOption
            .getOrElse(0)
        }
        def normalized(row: Vector[String]): Vector[String] =
          row.zipWithIndex.map { case (cell, column) =>
            if decimalScale(cell).isDefined then
              normalizeDecimal(cell, columnScales.lift(column).getOrElse(0))
            else cell
          }
        val actualRows = rows.map(normalized).sortBy(_.mkString("\u0001"))
        val expectedRows = reference.map(normalized).sortBy(_.mkString("\u0001"))
        if actualRows == expectedRows then "match"
        else s"mismatch rows=${rows.length} expected=${reference.length}"
      case (scala.util.Failure(error), _) =>
        s"mismatch ${error.getClass.getSimpleName}: ${Option(error.getMessage).getOrElse("")}"
      case _ => "unsupported no DuckDB oracle"

  private def printTable(
      queries: Vector[NamedSql],
      spark: Vector[EngineResult],
      trino: Vector[EngineResult],
  ): Unit =
    println("query\tspark_p50_ms\ttrino_p50_ms\tspark_status\ttrino_status")
    queries.foreach { query =>
      val sparkResult = spark
        .find(_.name == query.name)
        .getOrElse(EngineResult(query.name, Double.NaN, "unsupported"))
      val trinoResult = trino
        .find(_.name == query.name)
        .getOrElse(EngineResult(query.name, Double.NaN, "unsupported"))
      println(
        s"${query.name}\t${p50(sparkResult.p50Ms)}\t${p50(trinoResult.p50Ms)}\t${sparkResult.status}\t${trinoResult.status}",
      )
    }
    println(
      s"summary sparkSumMs=${spark.map(_.p50Ms).filter(!_.isNaN).sum} trinoSumMs=${trino.map(_.p50Ms).filter(!_.isNaN).sum} matchedSpark=${spark.count(_.status == "match")} matchedTrino=${trino.count(_.status == "match")}",
    )

  private def p50(value: Double): String =
    if value.isNaN then "NA"
    else java.lang.String.format(java.util.Locale.ROOT, "%.1f", Double.box(value))
