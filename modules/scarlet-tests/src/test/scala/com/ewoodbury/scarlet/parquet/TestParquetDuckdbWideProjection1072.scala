package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1072: DuckDB-written wide Parquet files (200 columns of mixed supported types) read
 * by Scarlet through narrow projections. Every query runs through DuckDB's `read_parquet` and
 * through Scarlet's `ParquetReader.source` with the full schema, and the two must agree, including
 * NULL rows (every third row). Projections pick 1 to 5 columns (first, last, scattered), filters
 * hit unselected columns, and aggregates run over unselected columns. Sorting, grouping and
 * filtering directly on a BOOLEAN column is refused by name; those pins record DuckDB's expected
 * rows.
 */
final class TestParquetDuckdbWideProjection1072
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val width = 200
  private val rows = 12

  private def kindAt(i: Int): ColumnKind =
    i % 5 match
      case 0 => ColumnKind.Int32
      case 1 => ColumnKind.Int64
      case 2 => ColumnKind.Float64
      case 3 => ColumnKind.Utf8
      case _ => ColumnKind.Bool

  private val schema: Vector[ColumnField] =
    (0 until width).toVector.map(i => ColumnField(s"c$i", kindAt(i)))

  private def expr(i: Int): String =
    "CASE WHEN r % 3 = 0 THEN NULL ELSE " + (i % 5 match
      case 0 => s"CAST(r * ${10 + i} AS INT)"
      case 1 => s"CAST(r * ${1000 + i} AS BIGINT)"
      case 2 => s"CAST(r AS DOUBLE) * ${1.5 + (i % 7) * 0.25}"
      case 3 => s"'s${i}_' || CAST(r AS VARCHAR)"
      case _ => if i % 10 == 0 then "true" else "false") + " END"

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var path: Option[Path] = None

  override def afterEach(): Unit =
    path.foreach { file =>
      Files.deleteIfExists(file)
      Files.deleteIfExists(file.getParent)
    }
    path = None
    super.afterEach()

  private def fixture(): Path =
    val dir = Files.createTempDirectory("wide-projection-1072")
    val file = dir.resolve("wide.parquet")
    val connection: Connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val selects = (0 until width).map(i => s"${expr(i)} AS c$i").mkString(", ")
        val _ = statement.execute(
          s"""COPY (SELECT $selects FROM generate_series(1, $rows) t(r)) TO '${file}' (FORMAT PARQUET)""",
        )
      finally statement.close()
    finally connection.close()
    path = Some(file)
    file

  private def duckRows(sql: String): List[Vector[Cell]] =
    val connection: Connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val result = statement.executeQuery(sql)
        try
          val meta = result.getMetaData
          val indexes = (1 to meta.getColumnCount).toList
          def loop(acc: List[Vector[Cell]]): List[Vector[Cell]] =
            if result.next() then
              val cells = indexes.map { index =>
                val value = result.getObject(index)
                if result.wasNull() then Cell.Null
                else
                  value match
                    case number: java.lang.Integer => Cell.Int32(number.intValue())
                    case number: java.lang.Long => Cell.Int64(number.longValue())
                    case number: java.lang.Double => Cell.Float64(number.doubleValue())
                    case number: java.lang.Number => Cell.Int64(number.longValue())
                    case flag: java.lang.Boolean => Cell.Bool(flag.booleanValue())
                    case text: String => Cell.Utf8(text)
                    case other => fail(s"unexpected DuckDB value $other")
              }
              loop(cells.toVector :: acc)
            else acc.reverse
          loop(List.empty)
        finally result.close()
      finally statement.close()
    finally connection.close()

  private def scarletRows(sql: String, file: Path): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(file, schema)))) match
      case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private def scarletValue(sql: String, file: Path): Option[Long] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(file, schema)))) match
      case QueryResult.Value(result, _) => result
      case other => fail(s"expected a scalar value, got $other")

  private def agree(sql: String): Unit =
    val file = fixture()
    scarletRows(sql, file) shouldBe duckRows(duckSql(sql, file))

  private def duckValue(sql: String, file: Path): Long =
    duckRows(duckSql(sql, file)) match
      case List(Vector(Cell.Int64(value))) => value
      case List(Vector(Cell.Int32(value))) => value.toLong
      case other => fail(s"expected a single numeric DuckDB value, got $other")

  private def agreeValue(sql: String, expected: Long): Unit =
    val file = fixture()
    scarletValue(sql, file) shouldBe Some(expected)
    duckValue(sql, file) shouldBe expected

  private def duckSql(sql: String, file: Path): String =
    sql.replaceAll("(?i) from t", s" FROM read_parquet('${file.toString}')")

  private def refused(sql: String, node: String): Unit =
    val file = fixture()
    val thrown = the[IllegalArgumentException] thrownBy scarletRows(sql, file)
    thrown.getMessage should include(node)

  "the first column only" should "project the first column of 200" in {
    agree("select c0 from t order by c0")
  }

  "the last text column only" should "project the last VARCHAR column" in {
    agree("select c198 from t order by c198")
  }

  "scattered columns" should "project first, middle and last columns" in {
    agree("select c0, c77, c150, c198 from t order by c0")
  }

  "aliased duplicate columns" should "be refused by name" in {
    // DuckDB returns each row's c0 twice.
    refused(
      "select c0 as first, c0 as second from t order by c0",
      "project ordinals must be unique",
    )
  }

  "a filter on an unselected column" should "restrict the narrow projection" in {
    agree("select c0, c198 from t where c5 > 100 order by c0")
  }

  "a LIKE filter on an unselected column" should "restrict the narrow projection" in {
    agree("select c3, c198 from t where c3 like 's3_1%' order by c3")
  }

  "a NULL filter on an unselected column" should "keep only the NULL rows" in {
    agree("select c0 from t where c0 is null order by c0")
  }

  "an aggregate over an unselected column" should "sum the BIGINT column" in {
    agreeValue("select sum(c1) from t", 48048)
  }

  "an average over an unselected column" should "average the DOUBLE column" in {
    agree("select avg(c2) from t")
  }

  "count over the whole file" should "count all rows" in {
    agreeValue("select count(*) from t", 12)
  }

  "a filter on the last column" should "keep only the matching rows" in {
    agree("select c0, c198 from t where c198 = 's198_2' order by c0")
  }

  "sorting by a BOOLEAN column" should "be refused by name" in {
    // DuckDB orders false before true, NULLs last.
    refused("select c199 from t order by c199", "sort by Bool is not supported")
  }

  "filtering on a BOOLEAN column" should "be refused by name" in {
    // DuckDB keeps the rows whose c4 is true.
    refused("select c0 from t where c4 order by c0", "a column is not supported")
  }

  "grouping by a BOOLEAN column" should "be refused by name" in {
    // DuckDB groups false, true and NULL.
    refused(
      "select c4, count(*) from t group by c4 order by c4",
      "group key Bool is not supported",
    )
  }
