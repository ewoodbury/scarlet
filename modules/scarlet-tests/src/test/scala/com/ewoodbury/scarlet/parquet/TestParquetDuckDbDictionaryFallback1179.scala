package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1179: DuckDB writes string and integer columns with cardinality high enough that
 * dictionary encoding falls back to plain mid-column (500 unique names over six row groups), with
 * a low-cardinality control (three distinct names over three row groups). Scarlet and DuckDB agree
 * on scans, equality and range filters, `GROUP BY`, and `COUNT(DISTINCT)`, including the all-NULL
 * row. No production files changed.
 */
class TestParquetDuckDbDictionaryFallback1179
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema =
    Vector(ColumnField("k", ColumnKind.Int32), ColumnField("name", ColumnKind.Utf8))

  "high-cardinality strings and ints" should "agree on scans, filters, grouping, and distinct counts" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS k, 'name-' || i AS name FROM range(500) t(i)
           |  UNION ALL SELECT CAST(NULL AS INT), CAST(NULL AS VARCHAR)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 100)""".stripMargin,
      )
      val tables = Map("t" -> ParquetReader.read(path, schema))
      scarletScalar("SELECT count(*) FROM t", tables) shouldBe Some(501L)
      duckText(s"SELECT count(*) FROM read_parquet('${path.toString}')") shouldBe Vector(
        Vector("501"),
      )
      scarletRows("SELECT k, name FROM t WHERE name = 'name-42'", tables) shouldBe List(
        Vector(Cell.Int32(42), Cell.Utf8("name-42")),
      )
      duckText(
        s"SELECT k, name FROM read_parquet('${path.toString}') WHERE name = 'name-42'",
      ) shouldBe
        Vector(Vector("42", "name-42"))
      scarletRows("SELECT k, name FROM t WHERE k >= 495 ORDER BY k", tables) shouldBe List(
        Vector(Cell.Int32(495), Cell.Utf8("name-495")),
        Vector(Cell.Int32(496), Cell.Utf8("name-496")),
        Vector(Cell.Int32(497), Cell.Utf8("name-497")),
        Vector(Cell.Int32(498), Cell.Utf8("name-498")),
        Vector(Cell.Int32(499), Cell.Utf8("name-499")),
      )
      duckText(
        s"SELECT k, name FROM read_parquet('${path.toString}') WHERE k >= 495 ORDER BY k",
      ) shouldBe
        Vector(
          Vector("495", "name-495"),
          Vector("496", "name-496"),
          Vector("497", "name-497"),
          Vector("498", "name-498"),
          Vector("499", "name-499"),
        )
      scarletRows("SELECT k, name FROM t WHERE k IS NULL", tables) shouldBe List(
        Vector(Cell.Null, Cell.Null),
      )
      duckText(s"SELECT k, name FROM read_parquet('${path.toString}') WHERE k IS NULL") shouldBe
        Vector(Vector("<null>", "<null>"))
      scarletRows(
        "SELECT k, count(*) AS n FROM t GROUP BY k ORDER BY k LIMIT 3",
        tables,
      ) shouldBe List(
        Vector(Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
      )
      duckText(
        s"SELECT k, count(*) AS n FROM read_parquet('${path.toString}') GROUP BY k ORDER BY k LIMIT 3",
      ) shouldBe
        Vector(Vector("0", "1"), Vector("1", "1"), Vector("2", "1"))
      scarletRows(
        "SELECT name, count(*) AS n FROM t GROUP BY name ORDER BY name LIMIT 3",
        tables,
      ) shouldBe List(
        Vector(Cell.Utf8("name-0"), Cell.Int64(1L)),
        Vector(Cell.Utf8("name-1"), Cell.Int64(1L)),
        Vector(Cell.Utf8("name-10"), Cell.Int64(1L)),
      )
      duckText(
        s"SELECT name, count(*) AS n FROM read_parquet('${path.toString}') GROUP BY name ORDER BY name LIMIT 3",
      ) shouldBe
        Vector(Vector("name-0", "1"), Vector("name-1", "1"), Vector("name-10", "1"))
      scarletScalar("SELECT count(DISTINCT name) FROM t", tables) shouldBe Some(500L)
      duckText(
        s"SELECT count(DISTINCT name) FROM read_parquet('${path.toString}')",
      ) shouldBe Vector(Vector("500"))
      scarletScalar("SELECT count(DISTINCT k) FROM t", tables) shouldBe Some(500L)
      duckText(s"SELECT count(DISTINCT k) FROM read_parquet('${path.toString}')") shouldBe Vector(
        Vector("500"),
      )
      scarletScalar("SELECT sum(k) FROM t", tables) shouldBe Some(124750L)
      duckText(s"SELECT sum(k) FROM read_parquet('${path.toString}')") shouldBe Vector(
        Vector("124750"),
      )
    }
  }

  "low-cardinality control" should "agree on equality filters and distinct counts" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS k, CAST('abc' || (i % 3) AS VARCHAR) AS name FROM range(60) t(i)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 20)""".stripMargin,
      )
      val tables = Map("t" -> ParquetReader.read(path, schema))
      scarletRows(
        "SELECT k, name FROM t WHERE name = 'abc1' ORDER BY k LIMIT 3",
        tables,
      ) shouldBe List(
        Vector(Cell.Int32(1), Cell.Utf8("abc1")),
        Vector(Cell.Int32(4), Cell.Utf8("abc1")),
        Vector(Cell.Int32(7), Cell.Utf8("abc1")),
      )
      duckText(
        s"SELECT k, name FROM read_parquet('${path.toString}') WHERE name = 'abc1' ORDER BY k LIMIT 3",
      ) shouldBe
        Vector(Vector("1", "abc1"), Vector("4", "abc1"), Vector("7", "abc1"))
      scarletScalar("SELECT count(DISTINCT name) FROM t", tables) shouldBe Some(3L)
      duckText(
        s"SELECT count(DISTINCT name) FROM read_parquet('${path.toString}')",
      ) shouldBe Vector(Vector("3"))
      scarletScalar("SELECT count(*) FROM t", tables) shouldBe Some(60L)
      duckText(s"SELECT count(*) FROM read_parquet('${path.toString}')") shouldBe Vector(
        Vector("60"),
      )
    }
  }

  private def scarletRows(sql: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private def scarletScalar(sql: String, tables: Map[String, Dataset[Row]]): Option[Long] =
    Sql.run(sql, tables) match
      case QueryResult.Value(value, _) => value
      case other => fail(s"expected a scalar value, got $other")

  private def duckText(sql: String): Vector[Vector[String]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val rs = connection.createStatement().executeQuery(sql)
      try
        val cols = rs.getMetaData.getColumnCount
        def loop(): Vector[Vector[String]] =
          if rs.next() then
            Vector.tabulate(cols)(i =>
              if rs.getObject(i + 1) == null then "<null>" else String.valueOf(rs.getObject(i + 1)),
            ) +: loop()
          else Vector.empty
        loop()
      finally rs.close()
    finally connection.close()

  private def withDuckDb(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-dict-1179")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()
