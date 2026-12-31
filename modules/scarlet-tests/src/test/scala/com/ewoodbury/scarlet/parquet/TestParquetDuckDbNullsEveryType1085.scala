package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1085: DuckDB-written Parquet files with NULLs in every supported column type, an
 * all-null row group, an all-null column, and row groups of one row, with filters (including
 * `IS NULL`), counts and aggregates. Every agreeing query is checked against DuckDB's own answer
 * on the same file.
 *
 * Two shapes are pinned as refusals: `count` of a BOOLEAN column beside another aggregate and
 * equality against a BOOLEAN literal, both refused by name in the reserved `SqlGroup` / predicate
 * binding. A single `count` of a BOOLEAN column still errors instead of refusing by name and is
 * pinned as pending. DuckDB expected rows are recorded in the assignment's `## Results`.
 */
final class TestParquetDuckDbNullsEveryType1085
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("i64", ColumnKind.Int64),
    ColumnField("f64", ColumnKind.Float64),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("txt", ColumnKind.Utf8),
    ColumnField("day", ColumnKind.Date),
    ColumnField("moment", ColumnKind.Timestamp),
    ColumnField("ghost", ColumnKind.Int32),
  )

  private val data = """SELECT * FROM (VALUES
    (CAST(1 AS INT), CAST(10000000000 AS BIGINT), CAST(1.5 AS DOUBLE), CAST(true AS BOOLEAN), CAST('Apple' AS VARCHAR), CAST(DATE '2024-02-29' AS DATE), CAST(TIMESTAMP '2024-02-29 12:00:00' AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(2 AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS BOOLEAN), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(3 AS INT), CAST(-7 AS BIGINT), CAST(-2.5 AS DOUBLE), CAST(false AS BOOLEAN), CAST('apple' AS VARCHAR), CAST(DATE '1969-12-31' AS DATE), CAST(TIMESTAMP '1969-12-31 23:59:59' AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(4 AS INT), CAST(42 AS BIGINT), CAST(0.0 AS DOUBLE), CAST(true AS BOOLEAN), CAST('' AS VARCHAR), CAST(DATE '1970-01-01' AS DATE), CAST(TIMESTAMP '1970-01-01 00:00:00' AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(5 AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS BOOLEAN), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(6 AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS BOOLEAN), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(7 AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS BOOLEAN), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(8 AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS BOOLEAN), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(9 AS INT), CAST(9999999999 AS BIGINT), CAST(99.9 AS DOUBLE), CAST(false AS BOOLEAN), CAST('éclair' AS VARCHAR), CAST(DATE '2024-01-01' AS DATE), CAST(TIMESTAMP '2024-01-01 00:00:01' AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(10 AS INT), CAST(42 AS BIGINT), CAST(1.5 AS DOUBLE), CAST(true AS BOOLEAN), CAST('Apple' AS VARCHAR), CAST(DATE '2024-02-29' AS DATE), CAST(TIMESTAMP '2024-02-29 12:00:00' AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(11 AS INT), CAST(-1 AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS BOOLEAN), CAST('100%' AS VARCHAR), CAST(DATE '2023-12-31' AS DATE), CAST(TIMESTAMP '2023-12-31 00:00:00' AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(12 AS INT), CAST(7 AS BIGINT), CAST(10.0 AS DOUBLE), CAST(false AS BOOLEAN), CAST(NULL AS VARCHAR), CAST(DATE '2025-01-01' AS DATE), CAST(TIMESTAMP '2025-01-01 00:00:00' AS TIMESTAMP), CAST(NULL AS INT))
  ) t(k, i64, f64, ok, txt, day, moment, ghost)"""

  private val single = """SELECT * FROM (VALUES
    (CAST(1 AS INT), CAST(10000000000 AS BIGINT), CAST(1.5 AS DOUBLE), CAST(true AS BOOLEAN), CAST('Apple' AS VARCHAR), CAST(DATE '2024-02-29' AS DATE), CAST(TIMESTAMP '2024-02-29 12:00:00' AS TIMESTAMP), CAST(NULL AS INT)),
    (CAST(2 AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS BOOLEAN), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), CAST(NULL AS INT))
  ) t(k, i64, f64, ok, txt, day, moment, ghost)"""

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  /** DuckDB's answer on the same file, as cells. */
  private def duckRows(path: Path, sql: String): List[Vector[Cell]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val rs =
          statement.executeQuery(sql.replace("from t", s"from read_parquet('${path.toString}')"))
        try
          val cols = rs.getMetaData.getColumnCount
          def loop(acc: List[Vector[Cell]]): List[Vector[Cell]] =
            if rs.next() then
              val row = Vector.tabulate(cols) { i =>
                val value = rs.getObject(i + 1)
                if rs.wasNull() then Cell.Null
                else
                  value match
                    case v: java.lang.Integer => Cell.Int32(v.intValue())
                    case v: java.lang.Long => Cell.Int64(v.longValue())
                    case v: java.math.BigInteger => Cell.Int64(v.longValueExact())
                    case v: java.lang.Double => Cell.Float64(v.doubleValue())
                    case v: java.lang.Boolean => Cell.Bool(v.booleanValue())
                    case v: java.time.LocalDate => Cell.Date(v.toEpochDay.toInt)
                    case v: java.time.LocalDateTime =>
                      Cell.Timestamp(
                        v.toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L + v.getNano / 1000L,
                      )
                    case v: java.sql.Timestamp =>
                      val local = v.toLocalDateTime
                      Cell.Timestamp(
                        local.toEpochSecond(
                          java.time.ZoneOffset.UTC,
                        ) * 1_000_000L + local.getNano / 1000L,
                      )
                    case _ => Cell.Utf8(rs.getString(i + 1))
              }
              loop(row :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def scarletRows(path: Path, sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows for $sql, found $other")

  private def scalarLong(path: Path, sql: String): Option[Long] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Value(result, _) => result
      case other => fail(s"expected a scalar for $sql, found $other")

  private def agreeScalar(path: Path, sql: String): Unit =
    scalarLong(path, sql) shouldBe
      duckRows(path, sql).headOption.map(_.headOption).flatten.collect { case Cell.Int64(v) => v }

  private def agree(path: Path, sql: String): Unit =
    scarletRows(path, sql) shouldBe duckRows(path, sql)

  private def refused(path: Path, sql: String, node: String): Unit =
    val thrown = intercept[IllegalArgumentException](scarletRows(path, sql))
    thrown.getMessage should include(node)

  private def withFile(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-1085")
    val path = dir.resolve("data.parquet")
    try
      duckExecute(
        s"COPY ($data) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 4)",
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  private def withSingle(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-1085-single")
    val path = dir.resolve("single.parquet")
    try
      duckExecute(
        s"COPY ($single) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 1)",
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  "the full scan" should "return every row, NULLs and duplicates included" in {
    withFile { path =>
      agree(path, "select k, i64, f64, ok, txt, day, moment, ghost from t order by k")
    }
  }

  "IS NULL on each type" should "find the null rows, including the all-null row group" in {
    withFile { path =>
      agree(path, "select k from t where i64 is null order by k")
      agree(path, "select k from t where f64 is null order by k")
      agree(path, "select k from t where ok is null order by k")
      agree(path, "select k from t where txt is null order by k")
      agree(path, "select k from t where day is null order by k")
      agree(path, "select k from t where moment is null order by k")
      agree(path, "select k from t where i64 is not null order by k")
      agree(path, "select k from t where ok is not null order by k")
    }
  }

  "an all-null column" should "answer IS NULL for every row and IS NOT NULL for none" in {
    withFile { path =>
      agree(path, "select k from t where ghost is null order by k")
      agree(path, "select k from t where ghost is not null order by k")
      agreeScalar(path, "select count(ghost) from t")
    }
  }

  "counts" should "count present values in every type" in {
    withFile { path =>
      agree(
        path,
        "select count(*), count(i64), count(f64), count(txt), count(day), count(moment), count(ghost) from t",
      )
      agreeScalar(path, "select count(*) from t")
    }
  }

  "filters on each type" should "keep the matching rows" in {
    withFile { path =>
      agree(path, "select k from t where i64 > 40 order by k")
      agree(path, "select k from t where i64 = 42 order by k")
      agree(path, "select k from t where f64 > 1.0 order by k")
      agree(path, "select k from t where txt = 'Apple' order by k")
      agree(path, "select k from t where day between '2024-01-01' and '2024-02-29' order by k")
      agree(
        path,
        "select k from t where moment between '2024-01-01 00:00:00' and '2024-02-29 23:59:59' order by k",
      )
      agree(path, "select k from t where k in (5, 6, 7, 8) order by k")
      agree(path, "select k, i64 from t where k = 5 order by k")
    }
  }

  "min and max" should "fold the row-group statistics" in {
    withFile { path =>
      agree(path, "select min(i64), max(i64) from t")
      agree(path, "select min(day), max(day) from t")
      agree(path, "select min(f64), max(f64) from t")
      agree(path, "select sum(i64), count(*) from t")
    }
  }

  "count of a BOOLEAN column" should "be refused by name beside another count" in {
    withFile { path =>
      refused(path, "select count(*), count(ok) from t", "count of Bool is not supported")
    }
  }

  "a single count of a BOOLEAN column" should "still error, pending DuckDB parity" in {
    // DuckDB returns 7. The single-aggregate path throws instead of the named refusal.
    withFile { path =>
      val thrown =
        intercept[IllegalArgumentException](scarletRows(path, "select count(ok) from t"))
      thrown.getMessage should include("Compare(Eq,3,3) does not apply")
    }
  }

  "equality against a BOOLEAN literal" should "be refused by name" in {
    withFile { path =>
      // DuckDB returns (1, 4, 10) for `ok = true` and (3, 9, 12) for `ok = false`.
      refused(
        path,
        "select k from t where ok = true order by k",
        "that SQL syntax is not supported",
      )
      refused(
        path,
        "select k from t where ok = false order by k",
        "that SQL syntax is not supported",
      )
    }
  }

  "row groups of one row" should "read the full and all-null rows" in {
    withSingle { path =>
      agree(path, "select k, i64, f64, ok, txt, day, moment, ghost from t order by k")
      agree(path, "select k from t where i64 is null order by k")
      agree(path, "select count(*), count(i64), count(txt), count(day) from t")
    }
  }

  "an empty file" should "answer counts with no rows" in {
    val dir = Files.createTempDirectory("scarlet-parquet-1085-empty")
    val path = dir.resolve("empty.parquet")
    try
      duckExecute(
        s"""COPY (SELECT CAST(NULL AS INT) AS k, CAST(NULL AS BIGINT) AS i64,
           |CAST(NULL AS DOUBLE) AS f64, CAST(NULL AS BOOLEAN) AS ok, CAST(NULL AS VARCHAR) AS txt,
           |CAST(NULL AS DATE) AS day, CAST(NULL AS TIMESTAMP) AS moment, CAST(NULL AS INT) AS ghost
           |WHERE false) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 4)""".stripMargin,
      )
      agree(path, "select count(*), count(i64), count(txt), count(day), count(moment) from t")
      agree(path, "select k from t where i64 is null order by k")
      agree(path, "select k, i64, f64, ok, txt, day, moment, ghost from t order by k")
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }
