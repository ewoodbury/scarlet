package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager}
import java.time.LocalDate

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
    val (queries, oracle) = duckQueries(settings)
    val sparkResults = runSpark(settings, dir, queries, oracle)
    val trinoResults = runTrino(settings, queries, oracle)
    printTable(queries, sparkResults, trinoResults)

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

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.ToString"))
  private def jdbcText(value: Any): String =
    Option(value) match
      case None => "null"
      case Some(decimal: java.math.BigDecimal) => decimal.toPlainString
      case Some(date: java.sql.Date) => LocalDate.ofEpochDay(date.getTime / 86400000L).toString
      case Some(timestamp: java.sql.Timestamp) => timestamp.toString
      case Some(other) => other.toString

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
    rows.map(row => Vector.tabulate(row.length)(index => sparkText(row.get(index))))

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.ToString"))
  private def sparkText(value: Any): String =
    Option(value) match
      case None => "null"
      case Some(decimal: java.math.BigDecimal) => decimal.toPlainString
      case Some(decimal: BigDecimal) => decimal.bigDecimal.toPlainString
      case Some(date: java.sql.Date) => LocalDate.ofEpochDay(date.getTime / 86400000L).toString
      case Some(timestamp: java.sql.Timestamp) => timestamp.toString
      case Some(_: Array[Byte]) => "binary"
      case Some(other) => other.toString

  private def runTrino(
      settings: Settings,
      queries: Vector[NamedSql],
      oracle: Map[String, Try[Vector[Vector[String]]]],
  ): Vector[EngineResult] =
    settings.trinoUrl match
      case None =>
        queries.map(query =>
          EngineResult(
            query.name,
            Double.NaN,
            "unsupported no Trino server configured (set TRINO_JDBC_URL)",
          ),
        )
      case Some(url) =>
        Class.forName("io.trino.jdbc.TrinoDriver")
        val connection = DriverManager.getConnection(url, "sa", "")
        try
          queries.map { query =>
            Try {
              val timed = timeRounds(settings, () => duckRows(connection, query.sql))
              EngineResult(query.name, timed._1, statusOf(Try(timed._2), oracle.get(query.name)))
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

  private def statusOf(
      actual: Try[Vector[Vector[String]]],
      expected: Option[Try[Vector[Vector[String]]]],
  ): String =
    (actual, expected) match
      case (scala.util.Success(rows), Some(scala.util.Success(reference))) =>
        if rows.sortBy(_.mkString("\u0001")) == reference.sortBy(_.mkString("\u0001")) then "match"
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
