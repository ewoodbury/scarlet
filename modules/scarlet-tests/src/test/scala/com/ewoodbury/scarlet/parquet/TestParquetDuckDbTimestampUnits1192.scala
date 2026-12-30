package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.LocalDate

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1192: DuckDB-written Parquet with `TIMESTAMP_MS`, `TIMESTAMP` (micros) and `DATE`
 * columns holding values before 1970, around the epoch, and far past and future (year 1 to 9999),
 * with NULLs. Scans, range filters, `MIN`/`MAX` and `date_trunc` are compared with DuckDB reading
 * the same file. Footer and page-statistics bounds for a millisecond leaf are in millis, so the
 * reader scales them to the micros `Timestamp` stores; `min`/`max` over a `TIMESTAMP_MS` column
 * returned raw millis until that scaling was added. Only `date_trunc('minute', …)` is bound, so
 * other units are pinned refusals.
 */
final class TestParquetDuckDbTimestampUnits1192
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("ms", ColumnKind.Timestamp),
    ColumnField("us", ColumnKind.Timestamp),
    ColumnField("dt", ColumnKind.Date),
  )

  private val data =
    """SELECT * FROM (VALUES
      |(CAST(1 AS INT), CAST('1969-12-31 23:59:59.999' AS TIMESTAMP_MS), CAST('1969-12-31 23:59:59.999999' AS TIMESTAMP), DATE '1969-12-31'),
      |(CAST(2 AS INT), CAST('1970-01-01 00:00:00.000' AS TIMESTAMP_MS), CAST('1970-01-01 00:00:00.000001' AS TIMESTAMP), DATE '1970-01-01'),
      |(CAST(3 AS INT), CAST('1970-01-01 00:00:00.001' AS TIMESTAMP_MS), CAST('1970-01-01 00:00:00.001000' AS TIMESTAMP), DATE '1970-01-01'),
      |(CAST(4 AS INT), CAST('1900-01-01 00:00:00.000' AS TIMESTAMP_MS), CAST('1900-06-15 12:30:45.123456' AS TIMESTAMP), DATE '1900-01-01'),
      |(CAST(5 AS INT), CAST('2261-12-31 23:59:59.999' AS TIMESTAMP_MS), CAST('2261-12-31 23:59:59.999999' AS TIMESTAMP), DATE '9999-12-31'),
      |(CAST(6 AS INT), CAST(NULL AS TIMESTAMP_MS), CAST('1678-01-01 00:00:00.000001' AS TIMESTAMP), DATE '0001-01-01'),
      |(CAST(7 AS INT), CAST('2024-02-29 12:00:00.500' AS TIMESTAMP_MS), CAST('2024-02-29 12:00:00.500000' AS TIMESTAMP), DATE '2024-02-29'),
      |(CAST(8 AS INT), CAST(NULL AS TIMESTAMP_MS), CAST(NULL AS TIMESTAMP), CAST(NULL AS DATE)),
      |(CAST(9 AS INT), CAST('1970-01-01 00:00:00.000' AS TIMESTAMP_MS), CAST('1970-01-01 00:00:00.000001' AS TIMESTAMP), DATE '1970-01-01')
      |) t(id, ms, us, dt)""".stripMargin

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def cellOf(value: Any, nullFlag: Boolean, stringFallback: String): Cell =
    if nullFlag then Cell.Null
    else
      value match
        case v: java.lang.Integer => Cell.Int32(v.intValue())
        case v: java.lang.Long => Cell.Int64(v.longValue())
        case v: java.lang.Double => Cell.Float64(v.doubleValue())
        case v: java.lang.Boolean => Cell.Bool(v.booleanValue())
        case v: java.math.BigDecimal => Cell.Decimal(10, 2, (v.doubleValue() * 100).toLong)
        case v: java.sql.Date => Cell.Date(v.toLocalDate.toEpochDay.toInt)
        case v: LocalDate => Cell.Date(v.toEpochDay.toInt)
        case v: java.sql.Timestamp =>
          val instant = v.toInstant()
          Cell.Timestamp(instant.getEpochSecond * 1000000L + instant.getNano / 1000)
        case v: String if v.matches("""\d{4}-\d{2}-\d{2}""") =>
          Cell.Date(LocalDate.parse(v).toEpochDay.toInt)
        case _ => Cell.Utf8(stringFallback)

  /** DuckDB's answer on the same file, as cells, in result order. */
  private def duckQuery(path: Path, sql: String): List[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs = statement.executeQuery(
          sql.replace("from t", s"from read_parquet('${path.toString}')"),
        )
        try
          val cols = rs.getMetaData.getColumnCount
          def loop(acc: List[Vector[Cell]]): List[Vector[Cell]] =
            if rs.next() then
              val row = Vector.tabulate(cols) { i =>
                val value = rs.getObject(i + 1)
                cellOf(value, rs.wasNull(), rs.getString(i + 1))
              }
              loop(row :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def answers(path: Path, sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case QueryResult.Value(value, _) => value.toList.map(v => Vector(Cell.Int64(v)))

  private def check(path: Path, sql: String): Unit =
    answers(path, sql) shouldBe duckQuery(path, sql)

  private def checkUnordered(path: Path, sql: String): Unit =
    val expected = duckQuery(path, sql)
    val found = answers(path, sql)
    found.sortBy(_.toString) shouldBe expected.sortBy(_.toString)

  private def refused(path: Path, sql: String, message: String): Unit =
    val failure =
      intercept[IllegalArgumentException] { answers(path, sql) }
    failure.getMessage should include(message)

  private def withFile(data: String, rowGroupSize: Int)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-1192")
    val path = dir.resolve("data.parquet")
    try
      duckExecute(
        s"COPY ($data) TO '${path.toString}' (FORMAT PARQUET, ROW_GROUP_SIZE $rowGroupSize)",
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  "scans" should "agree with DuckDB for TIMESTAMP_MS, TIMESTAMP and DATE extremes" in {
    withFile(data, 3) { path =>
      check(path, "select id, ms, us, dt from t order by id")
      check(path, "select id, ms from t order by id")
      check(path, "select id, us from t order by id")
      check(path, "select id, dt from t order by id")
    }
  }

  "range filters" should "agree with DuckDB, including pre-epoch and far-future values" in {
    withFile(data, 3) { path =>
      check(
        path,
        "select id from t where ms >= '1970-01-01' and ms < '1970-01-01 00:00:01' order by id",
      )
      check(path, "select id from t where ms < '1900-01-01' order by id")
      check(path, "select id from t where us < '1900-01-01' order by id")
      check(path, "select id from t where us >= '2261-01-01' order by id")
      check(path, "select id from t where ms = '2024-02-29 12:00:00.500' order by id")
      check(path, "select id from t where us = '1678-01-01 00:00:00.000001' order by id")
      check(path, "select id from t where dt >= DATE '2000-01-01' order by id")
      check(path, "select id from t where dt < DATE '1900-01-01' order by id")
      check(path, "select id from t where dt = DATE '9999-12-31' order by id")
    }
  }

  "NULL predicates" should "agree with DuckDB" in {
    withFile(data, 3) { path =>
      check(path, "select id from t where ms is null order by id")
      check(path, "select id from t where us is not null order by id")
      check(path, "select id from t where dt is null order by id")
      check(path, "select id from t where ms is not null and us is null order by id")
      check(path, "select count(*) from t where ms is null")
      check(path, "select count(*) from t where dt is null")
    }
  }

  "min and max" should "agree with DuckDB, in micros for TIMESTAMP_MS" in {
    withFile(data, 3) { path =>
      check(path, "select min(ms), max(ms) from t")
      check(path, "select min(us), max(us) from t")
      check(path, "select min(dt), max(dt) from t")
      check(path, "select min(ms), max(ms), min(us), max(us), min(dt), max(dt) from t")
      check(path, "select min(ms), max(ms) from t where id <= 4")
      check(path, "select min(us), max(us) from t where id <= 4")
    }
  }

  "date_trunc minute" should "agree with DuckDB for both timestamp units" in {
    withFile(data, 3) { path =>
      check(path, "select id, date_trunc('minute', us) from t order by id")
      check(path, "select id, date_trunc('minute', ms) from t order by id")
      checkUnordered(
        path,
        "select date_trunc('minute', us), count(*) from t group by date_trunc('minute', us)",
      )
      checkUnordered(
        path,
        "select date_trunc('minute', ms), count(*) from t group by date_trunc('minute', ms)",
      )
    }
  }

  "date_trunc other units" should "be refused by name" in {
    withFile(data, 3) { path =>
      refused(
        path,
        "select id, date_trunc('day', us) from t order by id",
        "a string is not supported",
      )
      refused(
        path,
        "select id, date_trunc('month', ms) from t order by id",
        "a string is not supported",
      )
      refused(path, "select date_trunc('year', dt) from t order by 1", "a string is not supported")
    }
  }

  "empty files" should "agree with DuckDB" in {
    withFile(
      "SELECT CAST(1 AS INT) AS id, CAST(NULL AS TIMESTAMP_MS) AS ms, CAST(NULL AS TIMESTAMP) AS us, CAST(NULL AS DATE) AS dt WHERE false",
      5,
    ) { path =>
      check(path, "select id, ms, us, dt from t order by id")
      check(path, "select count(*) from t")
      check(path, "select min(ms), max(us), min(dt) from t")
    }
  }
