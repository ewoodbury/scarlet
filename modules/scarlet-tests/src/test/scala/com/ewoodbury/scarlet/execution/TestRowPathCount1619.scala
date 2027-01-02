package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1619: pin the row-path count from the 1618 census in CI, the way 1604 pins
 * refusals. The corpus is the census corpus (TPC-H 22, ClickBench 43, TPC-DS 99, blind 96)
 * at small scale — TPC-H and TPC-DS SF 0.01, `hits` 10,000 rows — generated with DuckDB
 * `dbgen`/`dsdgen` into a temp directory, so the suite needs no external data. A query is
 * row-path when its measured run published no column batches or recorded a runtime fallback
 * (`publishedBatches == 0` or `fallbackCount > 0`); scalar results are classified by the
 * bound-plan `explain` path. `ExecutionMetrics.columnarPath` is not used: the census found
 * it lowers the unbound plan and reports `false` for 178 queries that publish batches.
 * Refused queries are skipped: they are a support gap, not a path.
 *
 * `row-path-queries.txt` lists exactly the census findings. The suite fails when a query
 * outside the list runs on rows, and when a listed query now runs on columns, so the list
 * only gets shorter.
 */
class TestRowPathCount1619 extends AnyFunSuite with Matchers with BeforeAndAfterAll:

  private val originalConf = EngineConfig.get
  private lazy val setup: (Path, Map[String, Map[String, Dataset[Row]]], Map[String, Option[Boolean]]) =
    val dir = Files.createTempDirectory("scarlet-1619")
    generate(dir)
    val built = Map(
      "tpch" -> loadSources(dir.resolve("tpch")),
      "tpcds" -> loadSources(dir.resolve("tpcds")),
      "click" -> loadSources(dir.resolve("click")),
      "blind" -> loadSources(dir.resolve("tpch")),
    )
    val classified = suites.flatMap { case (suite, queries) =>
      queries.map { case (name, sql) => s"$suite:$name" -> isRowPath(suite, built, sql) }
    }.toMap
    (dir, built, classified)

  private def classification: Map[String, Option[Boolean]] = setup._3

  private val tpchTables = Vector(
    "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
  )

  private val tpcdsTables = Vector(
    "call_center", "catalog_page", "catalog_returns", "catalog_sales", "customer",
    "customer_address", "customer_demographics", "date_dim", "household_demographics",
    "income_band", "inventory", "item", "promotion", "reason", "ship_mode", "store",
    "store_returns", "store_sales", "time_dim", "warehouse", "web_page", "web_returns",
    "web_sales", "web_site",
  )

  override def beforeAll(): Unit =
    super.beforeAll()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(originalConf.copy(threadPoolSize = 4, columnarExecution = true))
    val _ = setup

  override def afterAll(): Unit =
    EngineConfig.set(originalConf)
    super.afterAll()

  test("corpus is the census corpus: 260 queries, all classified or refused") {
    val total = suites.flatMap(_._2).size
    total shouldBe 260
    val counts = suites.map { case (suite, queries) => suite -> queries.size }.toMap
    counts("tpch") shouldBe 22
    counts("tpcds") shouldBe 99
    counts("click") shouldBe 43
    counts("blind") shouldBe 96
    suites.foreach { case (suite, queries) =>
      queries.foreach { case (name, _) =>
        classification.contains(s"$suite:$name") shouldBe true
      }
    }
  }

  test("row-path queries match row-path-queries.txt exactly") {
    val actual = classification.collect { case (key, Some(true)) => key }.toSet
    val expected = expectedRowPath
    val unexpected = actual.diff(expected)
    val fixed = expected.diff(actual)
    if unexpected.nonEmpty || fixed.nonEmpty then
      fail(
        "row-path list changed. unexpected row-path (add only with the lead): " +
          unexpected.toVector.sorted.mkString(", ") +
          ". now columnar (remove from row-path-queries.txt in this PR): " +
          fixed.toVector.sorted.mkString(", "),
      )
    actual shouldBe expected
  }

  /** `None` when the query is refused; otherwise whether it ran on rows. */
  private def isRowPath(
      suite: String,
      built: Map[String, Map[String, Dataset[Row]]],
      sql: String,
  ): Option[Boolean] =
    try
      Sql.run(sql, built(suite)) match
        case QueryResult.Rows(dataset) =>
          val metrics = dataset.collectMeasured().metrics
          Some(metrics.publishedBatches == 0L || metrics.fallbackCount > 0)
        case QueryResult.Value(_, _) =>
          val explain = Sql.explain(sql, built(suite))
          Some(!explain.linesIterator.exists(_.trim == "path: columnar"))
    catch case _: IllegalArgumentException => None

  private def suites: Vector[(String, Vector[(String, String)])] =
    Vector("tpch", "tpcds", "click", "blind").map { suite =>
      val dir = resourceDir(s"fallback-count/$suite")
      val queries = Files.list(dir).iterator.asScala.toVector
        .filter(_.getFileName.toString.endsWith(".sql"))
        .sorted
        .map { path =>
          (path.getFileName.toString.stripSuffix(".sql"), Files.readString(path).trim)
        }
      suite -> queries
    }

  private def expectedRowPath: Set[String] =
    val stream = getClass.getResourceAsStream("/fallback-count/row-path-queries.txt")
    require(stream != null, "missing row-path-queries.txt")
    val reader = new java.io.BufferedReader(new java.io.InputStreamReader(stream))
    try
      reader.lines().iterator.asScala.toVector
        .map(_.trim)
        .filter(line => line.nonEmpty && !line.startsWith("#"))
        .toSet
    finally reader.close()

  private def resourceDir(name: String): Path =
    val url = getClass.getResource(s"/$name")
    require(url != null, s"missing resource directory $name")
    Path.of(url.toURI)

  private def loadSources(dir: Path): Map[String, Dataset[Row]] =
    Files.list(dir).iterator.asScala.toVector
      .filter(_.getFileName.toString.endsWith(".parquet"))
      .map { path =>
        path.getFileName.toString.stripSuffix(".parquet") ->
          Dataset.fromSource(ParquetReader.source(path, ParquetReader.schema(path)))
      }
      .toMap

  private def generate(dir: Path): Unit =
    withConnection { connection => generateTpch(connection, dir) }
    withConnection { connection => generateTpcds(connection, dir) }
    withConnection { connection => generateHits(connection, dir) }

  private def withConnection(f: Connection => Unit): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try f(connection)
    finally connection.close()

  private def generateTpch(connection: Connection, base: Path): Unit =
    val dir = base.resolve("tpch")
    Files.createDirectories(dir)
    execute(connection, "INSTALL tpch")
    execute(connection, "LOAD tpch")
    execute(connection, "CALL dbgen(sf = 0.01)")
    tpchTables.foreach { table => copyTable(connection, table, dir.resolve(s"$table.parquet")) }

  private def generateTpcds(connection: Connection, base: Path): Unit =
    val dir = base.resolve("tpcds")
    Files.createDirectories(dir)
    execute(connection, "INSTALL tpcds")
    execute(connection, "LOAD tpcds")
    execute(connection, "CALL dsdgen(sf = 0.01)")
    tpcdsTables.foreach { table => copyTable(connection, table, dir.resolve(s"$table.parquet")) }

  private def generateHits(connection: Connection, base: Path): Unit =
    val dir = base.resolve("click")
    Files.createDirectories(dir)
    val columns = HitsLoad.fields.map { field =>
      val expr = field.kind match
        case LoadKind.Int64 => s"CAST(${longExpr(field.name)} AS BIGINT)"
        case LoadKind.Epoch => "CAST(TIMESTAMP '2013-07-14 00:00:00' + CAST(row_nr % 86400 AS INTEGER) * INTERVAL 1 SECOND AS TIMESTAMP)"
        case LoadKind.Day => "CAST(DATE '2013-07-01' + CAST(row_nr % 31 AS INTEGER) AS DATE)"
        case LoadKind.Utf8 => s"CAST(${textExpr(field.name)} AS VARCHAR)"
      s"$expr AS \"${field.name}\""
    }
    val sql =
      s"COPY (SELECT ${columns.mkString(", ")} FROM range(10000) AS hits_rows(row_nr)) " +
        s"TO '${sqlPath(dir.resolve("hits.parquet").toAbsolutePath)}' " +
        "(FORMAT PARQUET, COMPRESSION UNCOMPRESSED, ROW_GROUP_SIZE 65536)"
    execute(connection, sql)

  private def longExpr(name: String): String = name match
    case "UserID" => "CASE WHEN row_nr % 1000 = 0 THEN 435090932899640449 ELSE row_nr END"
    case "AdvEngineID" => "row_nr % 8"
    case "ResolutionWidth" => "800 + (row_nr % 200)"
    case "CounterID" => "CASE WHEN row_nr % 5 = 0 THEN 62 ELSE row_nr % 100 END"
    case "ClientIP" => "row_nr % 10000"
    case "WatchID" => "row_nr"
    case "RefererHash" => "CASE WHEN row_nr % 50 = 0 THEN 3594120000172545465 ELSE row_nr END"
    case "URLHash" => "CASE WHEN row_nr % 40 = 0 THEN 2868770270353813622 ELSE row_nr END"
    case "TraficSourceID" => "CASE WHEN row_nr % 7 = 0 THEN 6 ELSE -1 END"
    case "DontCountHits" => "0"
    case "IsDownload" => "0"
    case "IsRefresh" => "row_nr % 10"
    case "IsLink" => "row_nr % 2"
    case _ => "row_nr % 100"

  private def textExpr(name: String): String = name match
    case "SearchPhrase" => "CASE WHEN row_nr % 3 = 0 THEN '' ELSE 'phrase' || (row_nr % 1000) END"
    case "URL" =>
      "CASE WHEN row_nr % 4 = 0 THEN 'https://www.google.com/' || (row_nr % 100) " +
        "ELSE 'https://example.com/' || (row_nr % 100) END"
    case "Title" =>
      "CASE WHEN row_nr % 6 = 0 THEN 'Google ' || (row_nr % 50) ELSE 'page ' || (row_nr % 50) END"
    case "Referer" =>
      "CASE WHEN row_nr % 5 = 0 THEN '' ELSE 'https://www.example.com/' || (row_nr % 20) END"
    case "MobilePhoneModel" => "CASE WHEN row_nr % 2 = 0 THEN '' ELSE 'phone' || (row_nr % 5) END"
    case _ => "'x'"

  private def copyTable(connection: Connection, table: String, path: Path): Unit =
    execute(
      connection,
      s"COPY $table TO '${sqlPath(path.toAbsolutePath)}' (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)",
    )

  private def sqlPath(path: Path): String = path.toString.replace("'", "''")

  private def execute(connection: Connection, sql: String): Unit =
    val statement = connection.createStatement()
    try statement.execute(sql)
    finally statement.close()
