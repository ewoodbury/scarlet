package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{SortKey, WindowCall, WindowFn, WindowFrame}

/** Partitioned window ranking matches the driver ranking, row for row (595). */
final class TestColumnWindowParallel595 extends AnyFlatSpec with Matchers:

  private val fields = Vector(
    ColumnField("grp", ColumnKind.Int32),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )

  private def batchOf(rows: Vector[(Option[Int], Int, Int)]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.fromNullable(rows.map(_._1)),
        Int32Column(rows.map(_._2)),
        Int32Column(rows.map(_._3)),
      ),
      rows.size,
    )

  private def rankAll(
      batches: Seq[ColumnBatch],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
  ): ColumnBatch =
    val parts = batches.map(batch => ColumnSlices.slice(fields, batch))
    ColumnWindow
      .rank(
        parts,
        partitions,
        keys,
        calls,
        WindowFrame.wholePartition,
        PhysicalPlanner.activeQueryContext,
      )
      .headOption
      .flatMap(_.data.headOption)
      .map(_.batch)
      .getOrElse(fail("no window output"))

  private def reference(
      batches: Seq[ColumnBatch],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
  ): ColumnBatch =
    WideWindow.rank(batches, partitions, keys, calls, WindowFrame.wholePartition)

  private def int32At(out: ColumnBatch, ordinal: Int): Int32Column =
    out.columns.lift(ordinal) match
      case Some(column: Int32Column) => column
      case _ => fail(s"no Int32 column at $ordinal")

  private def int64At(out: ColumnBatch, ordinal: Int): Int64Column =
    out.columns.lift(ordinal) match
      case Some(column: Int64Column) => column
      case _ => fail(s"no Int64 column at $ordinal")

  private def picked(out: ColumnBatch): Vector[(Option[Int], Int, Long, Long, Long)] =
    val grp = int32At(out, 0)
    val k = int32At(out, 1)
    val rn = int64At(out, 3)
    val rank = int64At(out, 4)
    val dense = int64At(out, 5)
    (0 until out.length).map { row =>
      (
        if grp.isValid(row) then Some(grp.values(row)) else None,
        k.values(row),
        rn.values(row),
        rank.values(row),
        dense.values(row),
      )
    }.toVector

  private val calls = Vector(
    WindowCall(WindowFn.RowNumber, "rn"),
    WindowCall(WindowFn.Rank, "rk"),
    WindowCall(WindowFn.DenseRank, "dr"),
  )

  private val keys = Vector(SortKey(1, descending = false))

  "partitioned ranking" should "match the driver on many rows with ties and null keys" in {
    val rows = (0 until 2400).map { row =>
      val grp = if row % 17 == 0 then None else Some((row * 37) % 11)
      (grp, (row * 13) % 7, row)
    }.toVector
    val batches = Vector(
      batchOf(rows.slice(0, 800)),
      batchOf(rows.slice(800, 1600)),
      batchOf(rows.slice(1600, 2400)),
    )
    picked(rankAll(batches, Vector(0), keys, calls)) shouldBe
      picked(reference(batches, Vector(0), keys, calls))
  }

  it should "match the driver with two partition keys" in {
    val rows = (0 until 1600).map { row =>
      (Some((row * 5) % 4), (row * 11) % 5, row)
    }.toVector
    val batches = Vector(batchOf(rows.slice(0, 900)), batchOf(rows.slice(900, 1600)))
    picked(rankAll(batches, Vector(0, 1), Vector(SortKey(2, descending = false)), calls)) shouldBe
      picked(reference(batches, Vector(0, 1), Vector(SortKey(2, descending = false)), calls))
  }

  it should "match the driver on small input and with no partition key" in {
    val rows = Vector(
      (Some(1), 2, 10),
      (Some(1), 1, 20),
      (Some(2), 1, 30),
      (None, 1, 40),
    )
    val batches = Vector(batchOf(rows))
    picked(rankAll(batches, Vector(0), keys, calls)) shouldBe
      picked(reference(batches, Vector(0), keys, calls))
    picked(rankAll(batches, Vector.empty, Vector(SortKey(1, descending = false)), calls)) shouldBe
      picked(reference(batches, Vector.empty, Vector(SortKey(1, descending = false)), calls))
  }

  it should "rank an empty input" in {
    val batches = Vector(batchOf(Vector.empty))
    rankAll(batches, Vector(0), keys, calls).length shouldBe 0
    reference(batches, Vector(0), keys, calls).length shouldBe 0
  }
