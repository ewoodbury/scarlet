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
 * Assignment 1156: top-N and ORDER BY on DuckDB-written sorted files — int, string, and date keys
 * with NULLs and ties across multiple row groups (ROW_GROUP_SIZE 4). Scarlet and DuckDB agree on
 * ascending and descending top-N, full-order NULL placement, and grouped top-N.
 */
class TestParquetDuckDbSortedTopN1156 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val intSchema =
    Vector(ColumnField("k", ColumnKind.Int32), ColumnField("grp", ColumnKind.Int32))

  "int keys" should "agree on ascending and descending top-N" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS k, CAST(i % 3 AS INT) AS grp FROM range(12) t(i)
           |  UNION ALL SELECT CAST(NULL AS INT), CAST(0 AS INT)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 4)""".stripMargin,
      )
      val tables = Map("t" -> ParquetReader.read(path, intSchema))
      scarletRows("SELECT k, grp FROM t ORDER BY k ASC LIMIT 5", tables) shouldBe List(
        Vector(Cell.Int32(0), Cell.Int32(0)),
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
      )
      duckText(
        s"SELECT k, grp FROM read_parquet('${path.toString}') ORDER BY k ASC LIMIT 5",
      ) shouldBe Vector(
        Vector("0", "0"),
        Vector("1", "1"),
        Vector("2", "2"),
        Vector("3", "0"),
        Vector("4", "1"),
      )
      scarletRows("SELECT k, grp FROM t ORDER BY k DESC LIMIT 5", tables) shouldBe List(
        Vector(Cell.Int32(11), Cell.Int32(2)),
        Vector(Cell.Int32(10), Cell.Int32(1)),
        Vector(Cell.Int32(9), Cell.Int32(0)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      )
      duckText(
        s"SELECT k, grp FROM read_parquet('${path.toString}') ORDER BY k DESC LIMIT 5",
      ) shouldBe Vector(
        Vector("11", "2"),
        Vector("10", "1"),
        Vector("9", "0"),
        Vector("8", "2"),
        Vector("7", "1"),
      )
      scarletRows("SELECT k, grp FROM t ORDER BY k ASC", tables).lastOption shouldBe
        Some(Vector(Cell.Null, Cell.Int32(0)))
      duckText(
        s"SELECT k, grp FROM read_parquet('${path.toString}') ORDER BY k ASC",
      ).lastOption shouldBe
        Some(Vector("<null>", "0"))
    }
  }

  it should "agree on grouped top-N" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(i AS INT) AS k, CAST(i % 3 AS INT) AS grp FROM range(12) t(i)
           |  UNION ALL SELECT CAST(NULL AS INT), CAST(0 AS INT)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 4)""".stripMargin,
      )
      val tables = Map("t" -> ParquetReader.read(path, intSchema))
      scarletRows(
        "SELECT grp, count(*) AS n FROM t GROUP BY grp ORDER BY n DESC, grp LIMIT 2",
        tables,
      ) shouldBe List(Vector(Cell.Int32(0), Cell.Int64(5L)), Vector(Cell.Int32(1), Cell.Int64(4L)))
      duckText(
        s"SELECT grp, count(*) AS n FROM read_parquet('${path.toString}') GROUP BY grp ORDER BY n DESC, grp LIMIT 2",
      ) shouldBe Vector(Vector("0", "5"), Vector("1", "4"))
    }
  }

  "string keys" should "agree on descending top-N with ties and a NULL" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST(CASE i % 3 WHEN 0 THEN 'b' WHEN 1 THEN 'a' ELSE 'b' END AS VARCHAR) AS name,
           |         CAST(i AS INT) AS k FROM range(10) t(i)
           |  UNION ALL SELECT CAST(NULL AS VARCHAR), CAST(99 AS INT)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 4)""".stripMargin,
      )
      val schema = Vector(ColumnField("name", ColumnKind.Utf8), ColumnField("k", ColumnKind.Int32))
      val tables = Map("t" -> ParquetReader.read(path, schema))
      scarletRows("SELECT name, k FROM t ORDER BY name DESC, k ASC LIMIT 4", tables) shouldBe List(
        Vector(Cell.Utf8("b"), Cell.Int32(0)),
        Vector(Cell.Utf8("b"), Cell.Int32(2)),
        Vector(Cell.Utf8("b"), Cell.Int32(3)),
        Vector(Cell.Utf8("b"), Cell.Int32(5)),
      )
      duckText(
        s"SELECT name, k FROM read_parquet('${path.toString}') ORDER BY name DESC, k ASC LIMIT 4",
      ) shouldBe Vector(Vector("b", "0"), Vector("b", "2"), Vector("b", "3"), Vector("b", "5"))
      scarletRows("SELECT name, k FROM t ORDER BY name ASC, k ASC LIMIT 3", tables) shouldBe List(
        Vector(Cell.Utf8("a"), Cell.Int32(1)),
        Vector(Cell.Utf8("a"), Cell.Int32(4)),
        Vector(Cell.Utf8("a"), Cell.Int32(7)),
      )
    }
  }

  "date keys" should "agree on ascending and descending top-N" in {
    withDuckDb { path =>
      duckExecute(
        s"""COPY (
           |  SELECT CAST('2024-01-0' || (i % 3 + 1) AS DATE) AS d, CAST(i AS INT) AS k
           |  FROM range(10) t(i)
           |  UNION ALL SELECT CAST(NULL AS DATE), CAST(99 AS INT)
           |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed', ROW_GROUP_SIZE 4)""".stripMargin,
      )
      val schema = Vector(ColumnField("d", ColumnKind.Date), ColumnField("k", ColumnKind.Int32))
      val tables = Map("t" -> ParquetReader.read(path, schema))
      scarletRows("SELECT d, k FROM t ORDER BY d ASC, k ASC LIMIT 4", tables) shouldBe List(
        Vector(Cell.Date(19723), Cell.Int32(0)),
        Vector(Cell.Date(19723), Cell.Int32(3)),
        Vector(Cell.Date(19723), Cell.Int32(6)),
        Vector(Cell.Date(19723), Cell.Int32(9)),
      )
      duckText(
        s"SELECT d, k FROM read_parquet('${path.toString}') ORDER BY d ASC, k ASC LIMIT 4",
      ) shouldBe Vector(
        Vector("2024-01-01", "0"),
        Vector("2024-01-01", "3"),
        Vector("2024-01-01", "6"),
        Vector("2024-01-01", "9"),
      )
      scarletRows("SELECT d, k FROM t ORDER BY d DESC, k ASC LIMIT 3", tables) shouldBe List(
        Vector(Cell.Date(19725), Cell.Int32(2)),
        Vector(Cell.Date(19725), Cell.Int32(5)),
        Vector(Cell.Date(19725), Cell.Int32(8)),
      )
      duckText(
        s"SELECT d, k FROM read_parquet('${path.toString}') ORDER BY d DESC, k ASC LIMIT 3",
      ) shouldBe Vector(
        Vector("2024-01-03", "2"),
        Vector("2024-01-03", "5"),
        Vector("2024-01-03", "8"),
      )
    }
  }

  private def scarletRows(sql: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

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
    val dir = Files.createTempDirectory("scarlet-parquet-topn-1156")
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
