package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1046: Parquet round trips of all-null and sparse-null columns across many row groups.
 * Every fixture is written with Scarlet at several `rowGroupRows` values, read back with Scarlet
 * and DuckDB, and queried with counts, sums, and `IS NULL` / equality filters. All agree with
 * DuckDB, so the test pins the round trip; only the empty-input write is Scarlet-only, since the
 * writer refuses it by name (the schema comes from the first row).
 */
final class TestParquetRoundtripNullPages1046
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("d", ColumnKind.Float64),
  )

  private def render(cell: Cell): String = cell match
    case Cell.Null => "<null>"
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => value.toString
    case Cell.Utf8(value) => value
    case Cell.Bool(value) => value.toString
    case other => throw new IllegalStateException(s"unexpected cell $other")

  private def renderRow(row: Row): Vector[String] = row.cells.map(render)

  private def duckRows(path: Path, sql: String): Vector[Vector[String]] =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val rs = connection.createStatement().executeQuery(sql.replace("@FILE@", s"'$path'"))
      val cols = rs.getMetaData.getColumnCount
      def loop(): Vector[Vector[String]] =
        if rs.next() then
          (1 to cols).toVector.map(i =>
            if rs.getObject(i) == null then "<null>" else rs.getString(i),
          ) +: loop()
        else Vector.empty
      loop()
    finally connection.close()

  private def scarletQuery(path: Path, query: String): Vector[Vector[String]] =
    Sql.run(query, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(rows) => rows.collect().toVector.map(renderRow)
      case QueryResult.Value(value, _) => Vector(Vector(value.map(_.toString).getOrElse("<null>")))

  private def agree(path: Path, query: String): Unit =
    scarletQuery(path, query) shouldBe duckRows(
      path,
      query.replace("from t", "from read_parquet(@FILE@)"),
    )

  private def check(label: String, data: Dataset[Row], rowGroupRows: Int): Unit =
    val path = Files.createTempFile(s"nullpages1046-$label", ".parquet")
    try
      ParquetWriter.write(data, path, rowGroupRows)
      ParquetReader.read(path, schema).collect().toVector.map(renderRow) shouldBe
        duckRows(path, "select * from read_parquet(@FILE@) order by id")
      agree(path, "select count(*) from t")
      agree(path, "select count(v) from t")
      agree(path, "select count(v), count(s), count(d) from t")
      agree(path, "select sum(v) from t")
      agree(path, "select id, v, s, d from t where v is null order by id")
      agree(path, "select id, v, s, d from t where v is not null order by id")
      agree(path, "select id, v, s, d from t where s = 'x' order by id")
    finally Files.deleteIfExists(path)

  private def fixture(
      ids: Array[Int],
      values: Array[Int],
      valuePresent: Array[Boolean],
      strings: Array[String],
      stringPresent: Array[Boolean],
      doubles: Array[Double],
      doublePresent: Array[Boolean],
  ): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", ids, Array.fill(ids.length)(true)),
        WideInput.nullableInts("v", values, valuePresent),
        WideInput.nullableStrings("s", strings, stringPresent),
        WideInput.nullableDoubles("d", doubles, doublePresent),
      ),
      1,
    )

  "all-null columns" should "round-trip across row groups" in {
    check(
      "all-null",
      fixture(
        Array(1, 2, 3, 4),
        Array(0, 0, 0, 0),
        Array.fill(4)(false),
        Array("", "", "", ""),
        Array.fill(4)(false),
        Array(0.0, 0.0, 0.0, 0.0),
        Array.fill(4)(false),
      ),
      2,
    )
  }

  it should "round-trip one non-null value per row group" in {
    check(
      "one-per-group",
      fixture(
        Array(1, 2, 3, 4, 5),
        Array(10, 0, 20, 0, 30),
        Array(true, false, true, false, true),
        Array("a", "b", "c", "d", "e"),
        Array(true, false, true, false, true),
        Array(1.5, 2.5, 3.5, 4.5, 5.5),
        Array(true, false, true, false, true),
      ),
      1,
    )
  }

  it should "round-trip nulls at row-group boundaries" in {
    check(
      "boundaries",
      fixture(
        Array(1, 2, 3, 4, 5, 6),
        Array(0, 1, 0, 2, 0, 3),
        Array(false, true, false, true, false, true),
        Array("x", "y", "z", "x", "y", "z"),
        Array(true, false, true, false, true, false),
        Array(0.0, 1.0, 0.0, 2.0, 0.0, 3.0),
        Array(false, true, false, true, false, true),
      ),
      2,
    )
  }

  it should "round-trip sparse nulls in 33 rows at several row-group sizes" in {
    val n = 33
    val data = fixture(
      Array.tabulate(n)(_ + 1),
      Array.tabulate(n)(i => i * 10),
      Array.tabulate(n)(i => i % 5 == 0),
      Array.tabulate(n)(i => s"s$i"),
      Array.tabulate(n)(i => i % 4 != 0),
      Array.tabulate(n)(i => i * 1.5),
      Array.tabulate(n)(i => i % 3 != 0),
    )
    check("sparse-7", data, 7)
    check("sparse-3", data, 3)
    check("sparse-1", data, 1)
  }

  it should "round-trip duplicate rows with nulls" in {
    check(
      "duplicates",
      fixture(
        Array(1, 1, 2, 2, 3),
        Array(5, 5, 0, 7, 5),
        Array(true, true, false, true, false),
        Array("x", "x", "y", "x", "y"),
        Array(true, true, true, true, false),
        Array(2.5, 2.5, 0.0, 4.5, 0.0),
        Array(true, true, false, true, false),
      ),
      2,
    )
  }

  it should "refuse to write an empty collection" in {
    val empty = fixture(
      Array.empty[Int],
      Array.empty[Int],
      Array.empty[Boolean],
      Array.empty[String],
      Array.empty[Boolean],
      Array.empty[Double],
      Array.empty[Boolean],
    )
    val path = Files.createTempFile("nullpages1046-empty", ".parquet")
    try
      val thrown = intercept[IllegalArgumentException] {
        ParquetWriter.write(empty, path, 2)
      }
      thrown.getMessage should include("cannot write an empty collection")
    finally Files.deleteIfExists(path)
  }
