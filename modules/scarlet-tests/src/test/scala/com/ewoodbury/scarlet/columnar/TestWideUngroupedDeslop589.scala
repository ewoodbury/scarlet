package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/** Ungrouped aggregates after the measure/kind check consolidation. */
class TestWideUngroupedDeslop589 extends AnyFlatSpec with Matchers:

  private val intField = Vector(ColumnField("v", ColumnKind.Int32))

  private def ints(values: Array[Int], present: Array[Boolean] = Array.empty): ColumnBatch =
    val validity =
      if present.isEmpty then Validity.allValid(values.length)
      else Validity.packed(present)
    new ColumnBatch(
      Vector(LogicalType.Int32),
      Vector(Int32Column.of(values, validity, values.length)),
      values.length,
    )

  private def run(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      measures: Vector[Measure],
  ): ColumnBatch =
    WideUngrouped.aggregate(batches, fields, measures) match
      case Some((_, batch)) => batch
      case None => fail("expected an ungrouped aggregate result")

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns.lift(ordinal).getOrElse(fail(s"missing column $ordinal"))

  private def longAt(batch: ColumnBatch, ordinal: Int): Long =
    columnAt(batch, ordinal) match
      case column: Int64Column if column.isValid(0) => column.values(0)
      case _ => fail(s"column $ordinal is not a present Int64")

  private def intAt(batch: ColumnBatch, ordinal: Int): Int =
    columnAt(batch, ordinal) match
      case column: Int32Column if column.isValid(0) => column.values(0)
      case _ => fail(s"column $ordinal is not a present Int32")

  private def presentAt(batch: ColumnBatch, ordinal: Int): Boolean =
    columnAt(batch, ordinal).isValid(0)

  "aggregate" should "sum, min, max, and count ints across batches, skipping nulls" in {
    val result = run(
      Vector(
        ints(Array(1, 0, 3), Array(true, false, true)),
        ints(Array(2, 4)),
      ),
      intField,
      Vector(Measure.Sum(0), Measure.Min(0), Measure.Max(0), Measure.Present(0)),
    )
    result.length shouldBe 1
    longAt(result, 0) shouldBe 5
    longAt(result, 1) shouldBe 10
    intAt(result, 2) shouldBe 1
    intAt(result, 3) shouldBe 4
    longAt(result, 4) shouldBe 4
  }

  "aggregate" should "interleave COUNT(DISTINCT) between body measures" in {
    val result = run(
      Vector(ints(Array(1, 2, 2, 3, 2))),
      intField,
      Vector(Measure.Sum(0), Measure.Distinct(0), Measure.Min(0)),
    )
    longAt(result, 0) shouldBe 5
    longAt(result, 1) shouldBe 10
    longAt(result, 2) shouldBe 3
    intAt(result, 3) shouldBe 1
  }

  "aggregate" should "count distinct strings" in {
    val batch = BatchCodec.nullableStrings(Seq(Some("a"), Some("b"), Some("a"), None))
    val result = run(
      Vector(batch),
      Vector(ColumnField("s", ColumnKind.Utf8)),
      Vector(Measure.Distinct(0)),
    )
    longAt(result, 0) shouldBe 4
    longAt(result, 1) shouldBe 2
  }

  "aggregate" should "emit count zero, null measures, and distinct zero on empty input" in {
    val result = run(
      Vector(ints(Array.emptyIntArray)),
      intField,
      Vector(Measure.Sum(0), Measure.Distinct(0)),
    )
    longAt(result, 0) shouldBe 0
    presentAt(result, 1) shouldBe false
    longAt(result, 2) shouldBe 0
  }

  "aggregate" should "refuse decimal COUNT(DISTINCT) and unsupported measures" in {
    val decimal = DecimalColumn.of(4, 2, Array(150L), Validity.allValid(1), 1)
    val decimalBatch = new ColumnBatch(
      Vector(LogicalType.Decimal(4, 2)),
      Vector(decimal),
      1,
    )
    val decimalDistinct: Option[(Vector[ColumnField], ColumnBatch)] = WideUngrouped.aggregate(
      Vector(decimalBatch),
      Vector(ColumnField("d", ColumnKind.Decimal(4, 2))),
      Vector(Measure.Distinct(0)),
    )
    decimalDistinct.isEmpty shouldBe true
    val missingSource: Option[(Vector[ColumnField], ColumnBatch)] = WideUngrouped.aggregate(
      Vector(ints(Array(1))),
      intField,
      Vector(Measure.Sum(1)),
    )
    missingSource.isEmpty shouldBe true
    val stringSum: Option[(Vector[ColumnField], ColumnBatch)] = WideUngrouped.aggregate(
      Vector(BatchCodec.nullableStrings(Seq(Some("a")))),
      Vector(ColumnField("s", ColumnKind.Utf8)),
      Vector(Measure.Sum(0)),
    )
    stringSum.isEmpty shouldBe true
  }
