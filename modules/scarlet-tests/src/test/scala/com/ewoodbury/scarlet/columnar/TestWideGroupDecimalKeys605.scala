package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.Measure

/** Decimal group keys hash on the unscaled long, first-seen (605). */
final class TestWideGroupDecimalKeys605 extends AnyFlatSpec with Matchers:

  private val fields = Vector(
    ColumnField("d", ColumnKind.Decimal(4, 2)),
    ColumnField("i", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int64),
  )

  private def batch(
      keys: Array[Option[Long]],
      ints: Array[Int],
      values: Array[Option[Long]],
  ): ColumnBatch =
    val present = new Array[Boolean](keys.length)
    val unscaled = new Array[Long](keys.length)
    keys.zipWithIndex.foreach { (key, row) =>
      key.foreach { value =>
        unscaled(row) = value
        present(row) = true
      }
    }
    new ColumnBatch(
      Vector(LogicalType.Decimal(4, 2), LogicalType.Int32, LogicalType.Int64),
      Vector(
        DecimalColumn.of(
          4,
          2,
          unscaled,
          Validity.pack(keys.length, row => present(row)),
          keys.length,
        ),
        Int32Column.of(ints, Validity.allValid(ints.length), ints.length),
        Int64Column.fromNullable(values.toIndexedSeq),
      ),
      keys.length,
    )

  private def decimalColumn(out: ColumnBatch): DecimalColumn =
    out.columns.lift(0) match
      case Some(column: DecimalColumn) => column
      case _ => fail(s"no decimal key column in ${out.columns}")

  private def int64Column(out: ColumnBatch, ordinal: Int): Int64Column =
    out.columns.lift(ordinal) match
      case Some(column: Int64Column) => column
      case _ => fail(s"no Int64 column at $ordinal in ${out.columns}")

  private def counted(out: ColumnBatch): Vector[(Long, Long)] =
    val keys = decimalColumn(out)
    val counts = int64Column(out, 1)
    (0 until out.length).map(row => (keys.values(row), counts.values(row))).toVector

  "count" should "group by the unscaled decimal, keeping the null group" in {
    val input = Vector(
      batch(
        Array(Some(100L), Some(200L), Some(100L), None, Some(-100L)),
        Array(0, 0, 0, 0, 0),
        Array(Some(0L), Some(0L), Some(0L), Some(0L), Some(0L)),
      ),
    )
    val (_, out) = WideGroupList.aggregate(input, fields, Vector(0), Vector.empty)
    counted(out) shouldBe Vector((100L, 2L), (200L, 1L), (0L, 1L), (-100L, 1L))
  }

  it should "group a decimal key beside an int key" in {
    val input = Vector(
      batch(
        Array(Some(100L), Some(100L), Some(200L), Some(100L)),
        Array(1, 2, 1, 1),
        Array(Some(0L), Some(0L), Some(0L), Some(0L)),
      ),
    )
    val (_, out) = WideGroupList.aggregate(input, fields, Vector(0, 1), Vector.empty)
    val keys = decimalColumn(out)
    val ints = out.columns.lift(1) match
      case Some(column: Int32Column) => column
      case _ => fail("no int key column")
    val counts = int64Column(out, 2)
    (0 until out.length)
      .map(row => (keys.values(row), ints.values(row), counts.values(row)))
      .toVector shouldBe Vector((100L, 1, 2L), (100L, 2, 1L), (200L, 1, 1L))
  }

  "measures" should "sum, min, max, and count present values per decimal key" in {
    val input = Vector(
      batch(
        Array(Some(100L), Some(100L), Some(200L), Some(100L)),
        Array(0, 0, 0, 0),
        Array(Some(5L), None, Some(7L), Some(3L)),
      ),
    )
    val measures = Vector(
      Measure.Sum(2),
      Measure.Min(2),
      Measure.Max(2),
      Measure.Present(2),
    )
    val (_, out) = WideGroupList.aggregate(input, fields, Vector(0), measures)
    val keys = decimalColumn(out)
    val counts = int64Column(out, 1)
    val sums = int64Column(out, 2)
    val mins = int64Column(out, 3)
    val maxs = int64Column(out, 4)
    val presents = int64Column(out, 5)
    (0 until out.length).map { row =>
      (
        keys.values(row),
        counts.values(row),
        if sums.isValid(row) then Some(sums.values(row)) else None,
        if mins.isValid(row) then Some(mins.values(row)) else None,
        if maxs.isValid(row) then Some(maxs.values(row)) else None,
        presents.values(row),
      )
    }.toVector shouldBe Vector(
      (100L, 3L, Some(8L), Some(3L), Some(5L), 2L),
      (200L, 1L, Some(7L), Some(7L), Some(7L), 1L),
    )
  }

  "count" should "emit no groups for empty input" in {
    val input = Vector(batch(Array.empty, Array.empty, Array.empty))
    val (_, out) = WideGroupList.aggregate(input, fields, Vector(0), Vector.empty)
    out.length shouldBe 0
  }
