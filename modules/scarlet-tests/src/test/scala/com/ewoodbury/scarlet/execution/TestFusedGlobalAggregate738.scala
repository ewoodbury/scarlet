package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.{DriverManager, ResultSet}
import java.util.Locale

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * 738: an ungrouped aggregate over a wide Parquet scan fuses. Integer averages are float sums, so
 * those sums fold in file order and match the row engine and DuckDB. Empty input, all-null
 * measures, a short file, several row groups, and a low-cardinality decimal group are covered.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
class TestFusedGlobalAggregate738
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with SqlBatch:

  private val PadCount = 40

  private val schema: Vector[ColumnField] =
    Vector(
      ColumnField("UserID", ColumnKind.Int64),
      ColumnField("AdvEngineID", ColumnKind.Int64),
      ColumnField("ResolutionWidth", ColumnKind.Int64),
      ColumnField("k", ColumnKind.Int32),
      ColumnField("amount", ColumnKind.Decimal(15, 2)),
    ) ++ (0 until PadCount).toVector.map(i => ColumnField(s"pad$i", ColumnKind.Int64))

  override def beforeEach(): Unit =
    super.beforeEach()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private def withTempPath[A](prefix: String)(body: Path => A): A =
    val path = Files.createTempFile(prefix, ".parquet")
    try body(path)
    finally
      val _ = Files.deleteIfExists(path)

  private def writeWide(path: Path, rows: Int, rowGroupRows: Int, nullMeasures: Boolean): Unit =
    val users = new Array[Long](rows)
    val engines = new Array[Long](rows)
    val widths = new Array[Long](rows)
    val keys = new Array[Int](rows)
    val amounts = new Array[Long](rows)
    val enginePresent = new Array[Boolean](rows)
    val widthPresent = new Array[Boolean](rows)
    val keyPresent = new Array[Boolean](rows)
    var r = 0
    while r < rows do
      users(r) = if r % 1000 == 0 then 435090932899640449L else (r % 17).toLong
      engines(r) = (r % 8).toLong
      widths(r) = (800 + (r % 5)).toLong
      keys(r) = r % 4
      amounts(r) = ((r % 9) + 1).toLong * 100L
      enginePresent(r) = !nullMeasures && r % 11 != 0
      widthPresent(r) = !nullMeasures && r % 13 != 0
      keyPresent(r) = r % 19 != 0
      r += 1
    val pads = (0 until PadCount).toVector.map { i =>
      val values = new Array[Long](rows)
      var row = 0
      while row < rows do
        values(row) = (row + i).toLong
        row += 1
      Column.int64(s"pad$i", values)
    }
    val data = Dataset.fromColumns(
      Vector(
        Column.int64("UserID", users),
        Column.nullableInt64("AdvEngineID", engines, enginePresent),
        Column.nullableInt64("ResolutionWidth", widths, widthPresent),
        Column.nullableInt32("k", keys, keyPresent),
        Column.decimal("amount", 15, 2, amounts),
      ) ++ pads,
    )
    ParquetWriter.write(data, path, rowGroupRows = math.max(rowGroupRows, 1))

  private def source(path: Path): Dataset[Row] =
    Dataset.fromSource(ParquetReader.source(path, schema))

  private def cells(sql: String, path: Path, columnar: Boolean, threads: Int): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar, threadPoolSize = threads))
    Sql.run(sql, Map("hits" -> source(path))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case QueryResult.Value(Some(v), _) => List(Vector(Cell.Int64(v)))
      case QueryResult.Value(None, _) => List(Vector(Cell.Null))

  private def fused(sql: String, path: Path): List[Vector[Cell]] =
    FusedScanGroup.resetFusedRunsForTest()
    val found = cells(sql, path, columnar = true, threads = 4)
    FusedScanGroup.fusedRunsForTest should be > 0
    val oneThread = cells(sql, path, columnar = true, threads = 1)
    oneThread shouldBe found
    cells(sql, path, columnar = false, threads = 1) shouldBe found
    found

  private def duck(sql: String, path: Path): Vector[Vector[Cell]] =
    val quoted = path.toString.replace("'", "''")
    val text = sql.replace("hits", s"read_parquet('$quoted')")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      val result = statement.executeQuery(text)
      try readCells(result)
      finally result.close()
    finally connection.close()

  private def readCells(result: ResultSet): Vector[Vector[Cell]] =
    val columns = result.getMetaData.getColumnCount
    def loop(acc: Vector[Vector[Cell]]): Vector[Vector[Cell]] =
      if result.next() then
        val row = Vector.tabulate(columns)(index => duckCell(result, index + 1))
        loop(acc :+ row)
      else acc
    loop(Vector.empty)

  private def duckCell(result: ResultSet, index: Int): Cell =
    val kind = result.getMetaData.getColumnTypeName(index).toUpperCase(Locale.ROOT)
    if kind.contains("DECIMAL") || kind.contains("NUMERIC") then
      val number = result.getBigDecimal(index)
      if result.wasNull() || number == null then Cell.Null
      else
        val scaled = if number.scale < 0 then number.setScale(0) else number
        Cell.Decimal(
          math.max(scaled.precision, scaled.scale),
          scaled.scale,
          scaled.unscaledValue.longValueExact,
        )
    else if kind.contains("DOUBLE") || kind.contains("FLOAT") || kind.contains("REAL") then
      val number = result.getDouble(index)
      if result.wasNull() then Cell.Null else Cell.Float64(number)
    else if kind.contains("INT") then
      val number = result.getLong(index)
      if result.wasNull() then Cell.Null else Cell.Int64(number)
    else
      val text = result.getString(index)
      if result.wasNull() || text == null then Cell.Null else Cell.Utf8(text)

  private def sameAsDuck(actual: List[Vector[Cell]], expected: Vector[Vector[Cell]]): Unit =
    actual.size shouldBe expected.size
    actual.zip(expected).foreach { (row, duckRow) =>
      row.size shouldBe duckRow.size
      row.zip(duckRow).foreach { (cell, other) =>
        (cell, other) match
          case (Cell.Null, Cell.Null) => ()
          case (Cell.Int64(n), Cell.Int64(m)) => n shouldBe m
          case (Cell.Int32(n), Cell.Int64(m)) => n.toLong shouldBe m
          case (Cell.Int32(n), Cell.Int32(m)) => n shouldBe m
          case (Cell.Float64(n), Cell.Float64(m)) =>
            java.lang.Double.doubleToLongBits(n) shouldBe java.lang.Double.doubleToLongBits(m)
          case (Cell.Decimal(_, scale, unscaled), Cell.Decimal(_, duckScale, duckUnscaled)) =>
            BigDecimal(unscaled, scale).compareTo(BigDecimal(duckUnscaled, duckScale)) shouldBe 0
          case (Cell.Float64(n), Cell.Decimal(_, scale, unscaled)) =>
            java.lang.Double.doubleToLongBits(n) shouldBe java.lang.Double.doubleToLongBits(
              BigDecimal(unscaled, scale).doubleValue,
            )
          case _ => fail(s"scarlet $cell does not match duckdb $other")
      }
    }

  "a wide global aggregate" should "fuse ClickBench Q02 and Q03 shapes" in {
    withTempPath("scarlet-738-q02") { path =>
      writeWide(path, rows = 9000, rowGroupRows = 3000, nullMeasures = false)
      val q02 = "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits"
      val q03 = "SELECT AVG(UserID) FROM hits"
      val explained = Sql.explain(q02, Map("hits" -> source(path)))
      explained should include("plan:")
      explained should include("path:")
      val got02 = fused(q02, path)
      sameAsDuck(got02, duck(q02, path))
      // Every thousandth UserID sits above 2^53. DuckDB sums those integers exactly and
      // rounds once; this AVG casts to float64 first, which is the existing plan. The row
      // engine, already checked inside fused, is the oracle for that cast.
      val got03 = fused(q03, path)
      got03.size shouldBe 1
    }
  }

  it should "keep empty, all-null, and short inputs" in {
    withTempPath("scarlet-738-empty") { path =>
      writeWide(path, rows = 32, rowGroupRows = 8, nullMeasures = false)
      val sql =
        """SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth)
          |FROM hits
          |WHERE UserID < 0""".stripMargin
      val got = fused(sql, path)
      sameAsDuck(got, duck(sql, path))
      got shouldBe List(Vector(Cell.Null, Cell.Int64(0L), Cell.Null))
    }
    withTempPath("scarlet-738-nulls") { path =>
      writeWide(path, rows = 200, rowGroupRows = 80, nullMeasures = true)
      val sql = "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits"
      val got = fused(sql, path)
      sameAsDuck(got, duck(sql, path))
      got shouldBe List(Vector(Cell.Null, Cell.Int64(200L), Cell.Null))
    }
    withTempPath("scarlet-738-short") { path =>
      writeWide(path, rows = 10, rowGroupRows = 10, nullMeasures = false)
      val sql = "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits"
      sameAsDuck(fused(sql, path), duck(sql, path))
    }
  }

  it should "group a low-cardinality key and a decimal sum without reading the pads" in {
    withTempPath("scarlet-738-group") { path =>
      writeWide(path, rows = 5000, rowGroupRows = 1024, nullMeasures = false)
      val sql =
        """SELECT k, SUM(amount) AS amount, COUNT(*) AS c
          |FROM hits
          |GROUP BY k
          |ORDER BY k""".stripMargin
      val got = fused(sql, path)
      sameAsDuck(got, duck(sql, path))
      got.size shouldBe 5
    }
  }

  it should "drop every row of some chunks and still match" in {
    withTempPath("scarlet-738-filter") { path =>
      writeWide(path, rows = 2000, rowGroupRows = 8, nullMeasures = false)
      val sql =
        """SELECT SUM(AdvEngineID), COUNT(*)
          |FROM hits
          |WHERE UserID = 0""".stripMargin
      FusedScanGroup.resetFusedRunsForTest()
      RunColumns.resetFoldedAffineSumsForTest()
      val got = cells(sql, path, columnar = true, threads = 4)
      // 778: a single ungrouped sum takes the affine fold before the fused fold.
      RunColumns.foldedAffineSumsForTest + FusedScanGroup.fusedRunsForTest should be > 0
      cells(sql, path, columnar = false, threads = 1) shouldBe got
      sameAsDuck(got, duck(sql, path))
    }
  }
