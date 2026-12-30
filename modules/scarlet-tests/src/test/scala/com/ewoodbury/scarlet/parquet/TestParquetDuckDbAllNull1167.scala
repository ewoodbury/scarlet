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
 * Assignment 1167: DuckDB-written Parquet files whose columns are entirely NULL, whose row groups
 * are all NULL in one column while others carry data, and an empty file. Scans, `IS NULL` /
 * `IS NOT NULL` and comparison filters, and aggregates are compared with DuckDB on the same file.
 * Assignment 997 already covers scattered NULLs in int/string/double columns with footer
 * statistics; this suite adds entirely-NULL columns of every kind (int, long, double, decimal,
 * string, date, boolean) and all-NULL columns confined to single row groups.
 *
 * `count` over a boolean column and `ok = true` are refused by name in `SqlGroup` (reserved);
 * every other shape agrees.
 */
final class TestParquetDuckDbAllNull1167 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  /** DuckDB's answer on the same file, as cells, in file order. */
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
                if rs.wasNull() then Cell.Null
                else
                  value match
                    case v: java.lang.Integer => Cell.Int32(v.intValue())
                    case v: java.lang.Long => Cell.Int64(v.longValue())
                    case v: java.lang.Double => Cell.Float64(v.doubleValue())
                    case v: java.lang.Boolean => Cell.Bool(v.booleanValue())
                    case v: java.math.BigDecimal =>
                      Cell.Decimal(10, 2, (v.doubleValue() * 100).toLong)
                    case v: java.sql.Date => Cell.Date(v.toLocalDate.toEpochDay.toInt)
                    case _ => Cell.Utf8(rs.getString(i + 1))
              }
              loop(row :: acc)
            else acc
          loop(List.empty).reverse
        finally rs.close()
      finally statement.close()
    finally connection.close()

  private def rowsOf(path: Path, schema: Vector[ColumnField], sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows for $sql, found $other")

  /** A scalar aggregate as an optional long. */
  private def scalarLong(path: Path, schema: Vector[ColumnField], sql: String): Option[Long] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Value(result, _) => result
      case other => fail(s"expected a scalar for $sql, found $other")

  private def check(path: Path, schema: Vector[ColumnField], sql: String): Unit =
    rowsOf(path, schema, sql) shouldBe duckQuery(path, sql)

  private def refused(path: Path, schema: Vector[ColumnField], sql: String, node: String): Unit =
    val thrown = intercept[IllegalArgumentException](rowsOf(path, schema, sql))
    thrown.getMessage should include(node)

  private def withFile(data: String, rowGroupSize: Int)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-1167")
    val path = dir.resolve("data.parquet")
    try
      duckExecute(
        s"COPY ($data) TO '${path.toString}' (FORMAT PARQUET, ROW_GROUP_SIZE $rowGroupSize)",
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  private val allNullSchema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("i", ColumnKind.Int32),
    ColumnField("l", ColumnKind.Int64),
    ColumnField("d", ColumnKind.Float64),
    ColumnField("dec", ColumnKind.Decimal(10, 2)),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("dt", ColumnKind.Date),
    ColumnField("ok", ColumnKind.Bool),
  )

  private val allNullData =
    """SELECT * FROM (VALUES
      |(CAST(1 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(2 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(3 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(4 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(5 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(6 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(7 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(8 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(9 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(10 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(11 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN)),
      |(CAST(12 AS INT), CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS VARCHAR), CAST(NULL AS DATE), CAST(NULL AS BOOLEAN))
      |) t(id, i, l, d, dec, s, dt, ok)""".stripMargin

  "columns that are entirely null" should "scan as nulls" in {
    withFile(allNullData, 5) { path =>
      check(path, allNullSchema, "select id, i, l, d, dec, s, dt, ok from t order by id")
    }
  }

  it should "answer is null and is not null filters" in {
    withFile(allNullData, 5) { path =>
      check(path, allNullSchema, "select id from t where i is null order by id")
      check(path, allNullSchema, "select id from t where i is not null order by id")
      check(path, allNullSchema, "select id from t where s is null order by id")
      check(path, allNullSchema, "select id from t where dt is null order by id")
      check(path, allNullSchema, "select id from t where ok is null order by id")
      check(path, allNullSchema, "select id from t where l is null order by id")
      check(path, allNullSchema, "select id from t where dec is null order by id")
    }
  }

  it should "answer comparisons against null columns" in {
    withFile(allNullData, 5) { path =>
      check(path, allNullSchema, "select id from t where l > 1 order by id")
      check(path, allNullSchema, "select id from t where d > 1.5 order by id")
      check(path, allNullSchema, "select id from t where s = 'a' order by id")
    }
  }

  it should "count only the anchor column" in {
    withFile(allNullData, 5) { path =>
      check(
        path,
        allNullSchema,
        "select count(*), count(i), count(l), count(d), count(dec), count(s), count(dt) from t",
      )
      scalarLong(path, allNullSchema, "select count(*) from t where i is null") shouldBe Some(12)
      scalarLong(path, allNullSchema, "select count(*) from t where i is not null") shouldBe Some(
        0,
      )
    }
  }

  it should "fold min and max of all-null columns to null" in {
    withFile(allNullData, 5) { path =>
      check(
        path,
        allNullSchema,
        "select min(i), max(i), min(l), max(l), min(d), max(d), min(dec), max(dec), min(dt), max(dt) from t",
      )
    }
  }

  "count of a boolean column" should "be refused by name" in {
    withFile(allNullData, 5) { path =>
      refused(
        path,
        allNullSchema,
        "select count(*), count(ok) from t",
        "count of Bool is not supported",
      )
    }
  }

  "equality on a boolean column" should "be refused by name" in {
    withFile(allNullData, 5) { path =>
      refused(
        path,
        allNullSchema,
        "select id from t where ok = true order by id",
        "that SQL syntax is not supported",
      )
    }
  }

  private val groupSchema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("ok", ColumnKind.Bool),
    ColumnField("s", ColumnKind.Utf8),
  )

  private val groupData =
    """SELECT * FROM (VALUES
      |(CAST(1 AS INT), CAST(NULL AS INT), CAST(true AS BOOLEAN), CAST('a' AS VARCHAR)),
      |(CAST(2 AS INT), CAST(NULL AS INT), CAST(false AS BOOLEAN), CAST('b' AS VARCHAR)),
      |(CAST(3 AS INT), CAST(NULL AS INT), CAST(NULL AS BOOLEAN), CAST('c' AS VARCHAR)),
      |(CAST(4 AS INT), CAST(10 AS INT), CAST(true AS BOOLEAN), CAST('d' AS VARCHAR)),
      |(CAST(5 AS INT), CAST(20 AS INT), CAST(false AS BOOLEAN), CAST('e' AS VARCHAR)),
      |(CAST(6 AS INT), CAST(30 AS INT), CAST(NULL AS BOOLEAN), CAST('f' AS VARCHAR)),
      |(CAST(7 AS INT), CAST(NULL AS INT), CAST(true AS BOOLEAN), CAST('g' AS VARCHAR)),
      |(CAST(8 AS INT), CAST(NULL AS INT), CAST(false AS BOOLEAN), CAST('h' AS VARCHAR)),
      |(CAST(9 AS INT), CAST(NULL AS INT), CAST(NULL AS BOOLEAN), CAST('i' AS VARCHAR))
      |) t(id, v, ok, s)""".stripMargin

  "a column all null in some row groups" should "scan with the other groups' data" in {
    withFile(groupData, 3) { path =>
      check(path, groupSchema, "select id, v, ok, s from t order by id")
      check(path, groupSchema, "select id from t where v is null order by id")
      check(path, groupSchema, "select id from t where v > 15 order by id")
      check(path, groupSchema, "select id from t where ok is null order by id")
      scalarLong(path, groupSchema, "select count(v) from t") shouldBe Some(3)
      scalarLong(path, groupSchema, "select count(*) from t where v is null") shouldBe Some(6)
    }
  }

  "an empty file" should "scan and aggregate as empty" in {
    val schema = Vector(ColumnField("id", ColumnKind.Int32))
    withFile("SELECT CAST(1 AS INT) AS id WHERE false", 5) { path =>
      check(path, schema, "select id from t")
      check(path, schema, "select min(id), max(id) from t")
      scalarLong(path, schema, "select count(*) from t") shouldBe Some(0)
    }
  }
