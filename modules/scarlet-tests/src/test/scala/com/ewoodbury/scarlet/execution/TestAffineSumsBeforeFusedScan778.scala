package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 778: ungrouped sums of `source + constant` and `constant - source` over a Parquet
 * scan take the affine fold before the fused scan fold, so no computed column is materialized.
 * Shapes the affine fold declines still take the fused fold, and results match the row path.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestAffineSumsBeforeFusedScan778 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val rows = 40000
  private val schema = Vector(
    ColumnField("width", ColumnKind.Int64),
    ColumnField("k", ColumnKind.Int32),
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    RunColumns.resetFoldedAffineSumsForTest()
    FusedScanGroup.resetFusedRunsForTest()

  private val widths = Array.tabulate(rows)(i => 800L + (i % 5).toLong)
  private val widthPresent = Array.tabulate(rows)(i => i % 13 != 0)
  private val keys = Array.tabulate(rows)(i => i % 4)

  private def writeParquet(nullMeasures: Boolean, rowCount: Int = rows): java.nio.file.Path =
    val n = rowCount
    val data = Dataset.fromColumns(
      Vector(
        Column.nullableInt64(
          "width",
          widths.take(n),
          if nullMeasures then Array.fill(n)(false) else widthPresent.take(n),
        ),
        Column.int32("k", keys.take(n)),
      ),
    )
    val path = Files.createTempFile("affine778", ".parquet")
    ParquetWriter.write(data, path, rowGroupRows = 10000)
    path

  private def run(sql: String, path: java.nio.file.Path, threads: Int): List[Vector[Cell]] =
    EngineConfig.set(EngineConfig(columnarExecution = true, threadPoolSize = threads))
    Sql.run(sql, Map("hits" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private def rowPath(sql: String, path: java.nio.file.Path): List[Vector[Cell]] =
    EngineConfig.set(EngineConfig(columnarExecution = false, threadPoolSize = 1))
    Sql.run(sql, Map("hits" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private def expectedSum(delta: Long): Long =
    (0 until rows).filter(i => widthPresent(i)).map(i => widths(i) + delta).sum

  private def expectedNegated(delta: Long): Long =
    (0 until rows).filter(i => widthPresent(i)).map(i => delta - widths(i)).sum

  "the Q29 shape" should "take the affine fold, not the fused fold" in {
    val path = writeParquet(nullMeasures = false)
    try
      val got = run(
        "select sum(width + 0), sum(width + 89), sum(width), sum(width - 1) from hits",
        path,
        4,
      )
      got shouldBe List(
        Vector(
          Cell.Int64(expectedSum(0L)),
          Cell.Int64(expectedSum(89L)),
          Cell.Int64(expectedSum(0L)),
          Cell.Int64(expectedSum(-1L)),
        ),
      )
      RunColumns.foldedAffineSumsForTest shouldBe 1
      FusedScanGroup.fusedRunsForTest shouldBe 0
      run(
        "select sum(width + 0), sum(width + 89), sum(width), sum(width - 1) from hits",
        path,
        1,
      ) shouldBe got
      rowPath(
        "select sum(width + 0), sum(width + 89), sum(width), sum(width - 1) from hits",
        path,
      ) shouldBe got
    finally Files.deleteIfExists(path)
  }

  it should "fold constant-minus-source sums" in {
    val path = writeParquet(nullMeasures = false)
    try
      val got = run("select sum(1000 - width), sum(0 - width) from hits", path, 4)
      got shouldBe List(
        Vector(Cell.Int64(expectedNegated(1000L)), Cell.Int64(expectedNegated(0L))),
      )
      RunColumns.foldedAffineSumsForTest shouldBe 1
      FusedScanGroup.fusedRunsForTest shouldBe 0
      rowPath("select sum(1000 - width), sum(0 - width) from hits", path) shouldBe got
    finally Files.deleteIfExists(path)
  }

  it should "keep filters before the computes" in {
    val path = writeParquet(nullMeasures = false)
    try
      val sql = "select sum(width + 3), sum(width - 2) from hits where width > 801"
      val got = run(sql, path, 4)
      val kept = (0 until rows).filter(i => widthPresent(i) && widths(i) > 801)
      got shouldBe List(
        Vector(
          Cell.Int64(kept.map(i => widths(i) + 3L).sum),
          Cell.Int64(kept.map(i => widths(i) - 2L).sum),
        ),
      )
      RunColumns.foldedAffineSumsForTest shouldBe 1
      rowPath(sql, path) shouldBe got
    finally Files.deleteIfExists(path)
  }

  it should "stay null when no row presents" in {
    val path = writeParquet(nullMeasures = true)
    try
      run("select sum(width + 1), sum(width - 1) from hits", path, 4) shouldBe List(
        Vector(Cell.Null, Cell.Null),
      )
      RunColumns.foldedAffineSumsForTest shouldBe 1
    finally Files.deleteIfExists(path)
  }

  "an unsupported shape" should "still take the fused fold" in {
    val path = writeParquet(nullMeasures = false)
    try
      val sql = "select sum(width * 2), sum(width + 1) from hits"
      val got = run(sql, path, 4)
      RunColumns.foldedAffineSumsForTest shouldBe 0
      FusedScanGroup.fusedRunsForTest should be > 0
      rowPath(sql, path) shouldBe got
    finally Files.deleteIfExists(path)
  }

  "a keyed sum" should "still take the fused fold" in {
    val path = writeParquet(nullMeasures = false)
    try
      val sql = "select k, sum(width + 1) from hits group by k"
      val got = run(sql, path, 4)
      RunColumns.foldedAffineSumsForTest shouldBe 0
      FusedScanGroup.fusedRunsForTest should be > 0
      rowPath(sql, path).toSet shouldBe got.toSet
    finally Files.deleteIfExists(path)
  }
