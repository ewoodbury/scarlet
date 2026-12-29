package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  Int32Column,
  Int64Column,
  RuntimeFilter,
  Validity,
}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Join filters from more keys than the hashed filter takes, for a scan that is larger still. */
class TestLargeJoinFilter extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlBatch:

  private val Rows = 300000

  private def longs(rows: Int, present: Int => Boolean)(key: Int => Long): ColumnBatch =
    val validity = Validity.packed(Array.tabulate(rows)(present))
    val column = Int64Column.of(Array.tabulate(rows)(key), validity, rows)
    new ColumnBatch(Vector(column.logicalType), Vector(column), rows)

  private def ints(rows: Int)(key: Int => Int): ColumnBatch =
    val column = Int32Column.of(Array.tabulate(rows)(key), Validity.allValid(rows), rows)
    new ColumnBatch(Vector(column.logicalType), Vector(column), rows)

  "a build past the row limit" should "make an exact filter for a scan four times as large" in {
    val first = -500000L
    val build = Seq(
      longs(Rows / 2, _ => true)(row => first + row * 7L),
      longs(Rows / 2, _ % 5 != 0)(row => first + (row + Rows / 2) * 7L),
    )
    RuntimeFilter.build(build, 0, ColumnKind.Int64) shouldBe empty
    RuntimeFilter.build(build, 0, ColumnKind.Int64, Rows * 4L - 1L) shouldBe empty
    val filter = RuntimeFilter
      .build(build, 0, ColumnKind.Int64, Rows * 4L)
      .getOrElse(fail("expected a filter"))

    val held = (0 until Rows)
      .filter(row => row < Rows / 2 || (row - Rows / 2) % 5 != 0)
      .map(row => first + row * 7L)
      .toSet
    // Keys on both sides of the range, and a null in every eleventh row.
    val probe = longs(2200000, _ % 11 != 0)(row => first - 1000L + row)
    val kept = filter.filterBatch(probe, 0)
    val values = kept.columns.headOption match
      case Some(column: Int64Column) =>
        (0 until kept.length).map(row => Option.when(column.isValid(row))(column.values(row)))
      case other => fail(s"unexpected $other")
    values.count(_.isEmpty) shouldBe 200000
    values.flatten shouldBe
      (0 until 2200000).filter(_ % 11 != 0).map(first - 1000L + _).filter(held)
  }

  it should "make none when the keys are too far apart for a bitmap" in {
    val many = Rows * 100L
    RuntimeFilter.build(
      Seq(longs(Rows, _ => true)(_ * 1000L)),
      0,
      ColumnKind.Int64,
      many,
    ) shouldBe empty
    val ends =
      longs(Rows, _ => true)(row => if row == 0 then Long.MinValue else Long.MaxValue - row)
    RuntimeFilter.build(Seq(ends), 0, ColumnKind.Int64, many) shouldBe empty
    RuntimeFilter.build(Seq(longs(Rows, _ => false)(_.toLong)), 0, ColumnKind.Int64, many) shouldBe
      empty
  }

  it should "cover the int range from its least to its greatest key" in {
    val build = ints(Rows)(row => Int.MaxValue - row)
    val filter = RuntimeFilter
      .build(Seq(build), 0, ColumnKind.Int32, Rows * 4L)
      .getOrElse(fail("expected a filter"))
    filter.filterBatch(build, 0).length shouldBe Rows
    filter.filterBatch(ints(1000)(row => Int.MinValue + row), 0).length shouldBe 0
    filter.filterBatch(ints(1000)(row => Int.MaxValue - Rows - row), 0).length shouldBe 0
  }

  "a join of a file with many keys" should "drop the file's other rows and keep the result" in {
    val rows = Rows * 5
    val path = Files.createTempFile("scarlet-large-filter", ".parquet")
    try
      ParquetWriter.write(
        Dataset.fromColumns(
          Vector(
            Column.int64("k", Array.tabulate(rows)(_.toLong)),
            Column.int64("v", Array.tabulate(rows)(row => row % 101L)),
          ),
        ),
        path,
        rowGroupRows = 200000,
      )
      val fields = Vector(ColumnField("k", ColumnKind.Int64), ColumnField("v", ColumnKind.Int64))
      val build = Dataset.fromColumns(Vector(Column.int64("b", Array.tabulate(Rows)(_ * 5L))))
      EngineConfig.set(base.copy(columnarExecution = true, threadPoolSize = 4))
      RuntimeFilter.resetForTest()
      val found = Sql.run(
        "SELECT COUNT(*), SUM(v) FROM t JOIN b ON k = b",
        Map("t" -> Dataset.fromSource(ParquetReader.source(path, fields)), "b" -> build),
      ) match
        case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
        case _ => fail("expected rows")
      RuntimeFilter.filtersBuiltForTest shouldBe 1
      found shouldBe List(
        Vector(Cell.Int64(Rows.toLong), Cell.Int64((0 until Rows).map(_ * 5L % 101L).sum)),
      )
    finally
      val _ = Files.deleteIfExists(path)
  }
