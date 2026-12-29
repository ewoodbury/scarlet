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
 * Assignment 1141: DuckDB-written DECIMAL columns at precisions 4, 9, and 18, several scales,
 * negative values, zero, NULLs, and precision min/max values. Scarlet reads the file cell for
 * cell; sums and range filters over the decimal columns agree with DuckDB's `read_parquet`.
 */
class TestParquetDuckDbDecimalColumns1141
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("a", ColumnKind.Decimal(4, 2)),
    ColumnField("b", ColumnKind.Decimal(9, 3)),
    ColumnField("c", ColumnKind.Decimal(18, 6)),
    ColumnField("d", ColumnKind.Decimal(18, 0)),
  )

  private val expected = Vector(
    Vector(
      Cell.Decimal(4, 2, -9999L),
      Cell.Decimal(9, 3, -999999999L),
      Cell.Decimal(18, 6, -999999999999999999L),
      Cell.Decimal(18, 0, -999999999999999999L),
    ),
    Vector(
      Cell.Decimal(4, 2, 9999L),
      Cell.Decimal(9, 3, 999999999L),
      Cell.Decimal(18, 6, 999999999999999999L),
      Cell.Decimal(18, 0, 999999999999999999L),
    ),
    Vector(
      Cell.Decimal(4, 2, 0L),
      Cell.Decimal(9, 3, 0L),
      Cell.Decimal(18, 6, 0L),
      Cell.Decimal(18, 0, 0L),
    ),
    Vector(
      Cell.Decimal(4, 2, -1234L),
      Cell.Decimal(9, 3, -123456L),
      Cell.Decimal(18, 6, -123456789123456L),
      Cell.Decimal(18, 0, -42L),
    ),
    Vector(
      Cell.Decimal(4, 2, 725L),
      Cell.Decimal(9, 3, 42001L),
      Cell.Decimal(18, 6, 1000001L),
      Cell.Decimal(18, 0, 7L),
    ),
    Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null),
    Vector(
      Cell.Decimal(4, 2, 110L),
      Cell.Decimal(9, 3, 999999999L),
      Cell.Decimal(18, 6, 500000000000500000L),
      Cell.Decimal(18, 0, 123456789012345678L),
    ),
  )

  "DuckDB-written decimals" should "read cell for cell at precisions 4, 9, and 18" in {
    withDuckDb { path =>
      duckExecute(writeSql(path))
      ParquetReader.read(path, schema).collect().map(_.cells).toVector shouldBe expected
      duckText(s"SELECT * FROM read_parquet('${path.toString}')") shouldBe Vector(
        Vector("-99.99", "-999999.999", "-999999999999.999999", "-999999999999999999"),
        Vector("99.99", "999999.999", "999999999999.999999", "999999999999999999"),
        Vector("0.00", "0.000", "0.000000", "0"),
        Vector("-12.34", "-123.456", "-123456789.123456", "-42"),
        Vector("7.25", "42.001", "1.000001", "7"),
        Vector("<null>", "<null>", "<null>", "<null>"),
        Vector("1.10", "999999.999", "500000000000.500000", "123456789012345678"),
      )
    }
  }

  it should "agree on sums over every decimal column" in {
    withDuckDb { path =>
      duckExecute(writeSql(path))
      val tables = Map("t" -> ParquetReader.read(path, schema))
      scarletRows("SELECT sum(a), sum(b), sum(c), sum(d) FROM t", tables) shouldBe List(
        Vector(
          Cell.Decimal(18, 2, -399L),
          Cell.Decimal(18, 3, 999918544L),
          Cell.Decimal(18, 6, 499876543212376545L),
          Cell.Decimal(18, 0, 123456789012345643L),
        ),
      )
      duckText(
        s"SELECT sum(a), sum(b), sum(c), sum(d) FROM read_parquet('${path.toString}')",
      ) shouldBe Vector(
        Vector("-3.99", "999918.544", "499876543212.376545", "123456789012345643"),
      )
    }
  }

  it should "agree on range filters over decimal columns" in {
    withDuckDb { path =>
      duckExecute(writeSql(path))
      val tables = Map("t" -> ParquetReader.read(path, schema))
      scarletRows("SELECT a, b FROM t WHERE a > 0 ORDER BY a", tables) shouldBe List(
        Vector(Cell.Decimal(4, 2, 110L), Cell.Decimal(9, 3, 999999999L)),
        Vector(Cell.Decimal(4, 2, 725L), Cell.Decimal(9, 3, 42001L)),
        Vector(Cell.Decimal(4, 2, 9999L), Cell.Decimal(9, 3, 999999999L)),
      )
      duckText(
        s"SELECT a, b FROM read_parquet('${path.toString}') WHERE a > 0 ORDER BY a",
      ) shouldBe Vector(
        Vector("1.10", "999999.999"),
        Vector("7.25", "42.001"),
        Vector("99.99", "999999.999"),
      )
      scarletRows("SELECT c, d FROM t WHERE c < 0 ORDER BY c", tables) shouldBe List(
        Vector(
          Cell.Decimal(18, 6, -999999999999999999L),
          Cell.Decimal(18, 0, -999999999999999999L),
        ),
        Vector(Cell.Decimal(18, 6, -123456789123456L), Cell.Decimal(18, 0, -42L)),
      )
    }
  }

  private def writeSql(path: Path): String =
    s"""COPY (
       |  SELECT * FROM (VALUES
       |    (CAST('-99.99' AS DECIMAL(4,2)), CAST('-999999.999' AS DECIMAL(9,3)),
       |     CAST('-999999999999.999999' AS DECIMAL(18,6)), CAST('-999999999999999999' AS DECIMAL(18,0))),
       |    (CAST('99.99' AS DECIMAL(4,2)), CAST('999999.999' AS DECIMAL(9,3)),
       |     CAST('999999999999.999999' AS DECIMAL(18,6)), CAST('999999999999999999' AS DECIMAL(18,0))),
       |    (CAST('0.00' AS DECIMAL(4,2)), CAST('0.000' AS DECIMAL(9,3)),
       |     CAST('0.000000' AS DECIMAL(18,6)), CAST('0' AS DECIMAL(18,0))),
       |    (CAST('-12.34' AS DECIMAL(4,2)), CAST('-123.456' AS DECIMAL(9,3)),
       |     CAST('-123456789.123456' AS DECIMAL(18,6)), CAST('-42' AS DECIMAL(18,0))),
       |    (CAST('7.25' AS DECIMAL(4,2)), CAST('42.001' AS DECIMAL(9,3)),
       |     CAST('1.000001' AS DECIMAL(18,6)), CAST('7' AS DECIMAL(18,0))),
       |    (NULL::DECIMAL(4,2), NULL::DECIMAL(9,3), NULL::DECIMAL(18,6), NULL::DECIMAL(18,0)),
       |    (CAST('1.10' AS DECIMAL(4,2)), CAST('999999.999' AS DECIMAL(9,3)),
       |     CAST('500000000000.5' AS DECIMAL(18,6)), CAST('123456789012345678' AS DECIMAL(18,0)))
       |  ) AS t(a, b, c, d)
       |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION 'uncompressed')""".stripMargin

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
    val dir = Files.createTempDirectory("scarlet-parquet-decimal-1141")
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
