package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

final class TestWideUngrouped extends AnyFlatSpec with Matchers:

  private def longValue(batch: ColumnBatch, column: Int, row: Int): Option[Long] =
    val found = batch.columns.lift(column)
    found.flatMap { col =>
      if !col.isValid(row) then None
      else
        col match
          case c: Int64Column => Some(c.values(row))
          case c: Int32Column => Some(c.values(row).toLong)
          case c: DecimalColumn => Some(c.values(row))
          case other => fail(s"unexpected $other")
    }

  private val fields = Vector(
    ColumnField("v", ColumnKind.Int32),
    ColumnField("w", ColumnKind.Int64),
    ColumnField("d", ColumnKind.Decimal(10, 2)),
  )

  private def decimals(values: Seq[Option[Long]]): DecimalColumn =
    DecimalColumn.of(
      10,
      2,
      values.map(_.getOrElse(0L)).toArray,
      Validity.packed(values.map(_.isDefined).toArray),
      values.length,
    )

  private def input: Seq[ColumnBatch] =
    val columns = Vector[Column](
      Int32Column.fromNullable(Seq(Some(3), Some(1), None, Some(3), Some(2))),
      Int64Column.fromNullable(Seq(Some(10L), None, Some(-5L), Some(10L), None)),
      decimals(Seq(Some(100L), Some(200L), None, Some(100L), Some(50L))),
    )
    Seq(new ColumnBatch(columns.map(_.logicalType), columns, 5))

  "ungrouped measures" should "fold sums, min, max, present, and distinct in one row" in {
    val measures = Vector(
      Measure.Sum(0),
      Measure.Min(0),
      Measure.Max(1),
      Measure.Present(1),
      Measure.Distinct(0),
      Measure.Distinct(1),
      Measure.Sum(2),
    )
    val (out, batch) = WideUngrouped.aggregate(input, fields, measures).get
    out.map(_.name) shouldBe
      Vector("count", "sum", "min", "max", "present", "distinct", "distinct2", "sum2")
    batch.length shouldBe 1
    longValue(batch, 0, 0) shouldBe Some(5L)
    longValue(batch, 1, 0) shouldBe Some(9L)
    longValue(batch, 2, 0) shouldBe Some(1L)
    longValue(batch, 3, 0) shouldBe Some(10L)
    longValue(batch, 4, 0) shouldBe Some(3L)
    longValue(batch, 5, 0) shouldBe Some(3L)
    longValue(batch, 6, 0) shouldBe Some(2L)
    longValue(batch, 7, 0) shouldBe Some(450L)
    val (_, listed) = WideGroupList.aggregate(input, fields, Vector.empty, measures)
    listed.columns.map(_.logicalType) shouldBe batch.columns.map(_.logicalType)
    (0 until listed.columns.length).foreach { column =>
      longValue(listed, column, 0) shouldBe longValue(batch, column, 0)
    }
  }

  it should "emit one zero row on empty input" in {
    val measures = Vector(Measure.Sum(0), Measure.Distinct(1))
    val (_, batch) = WideUngrouped.aggregate(Seq.empty, fields, measures).get
    batch.length shouldBe 1
    longValue(batch, 0, 0) shouldBe Some(0L)
    longValue(batch, 1, 0) shouldBe empty
    longValue(batch, 2, 0) shouldBe Some(0L)
  }

  it should "leave measures null on all-null input" in {
    val columns = Vector[Column](
      Int32Column.fromNullable(Seq(None, None)),
      Int64Column.fromNullable(Seq(None, None)),
      decimals(Seq(None, None)),
    )
    val batch = new ColumnBatch(columns.map(_.logicalType), columns, 2)
    val measures = Vector(Measure.Sum(0), Measure.Min(0), Measure.Distinct(0))
    val (_, out) = WideUngrouped.aggregate(Seq(batch), fields, measures).get
    longValue(out, 0, 0) shouldBe Some(2L)
    longValue(out, 1, 0) shouldBe empty
    longValue(out, 2, 0) shouldBe empty
    longValue(out, 3, 0) shouldBe Some(0L)
  }

  it should "decline a decimal distinct" in {
    WideUngrouped.aggregate(input, fields, Vector(Measure.Distinct(2))) shouldBe empty
  }
