package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

class TestDistinctKernelDeslop extends AnyFlatSpec with Matchers:

  private def batchOf(column: Column): ColumnBatch =
    new ColumnBatch(Vector(column.logicalType), Vector(column), column.length)

  private def intValues(batch: ColumnBatch): Seq[Option[Int]] =
    val column = ColumnHash.int32At(batch, 0)
    (0 until batch.length).map(row => if (column.isValid(row)) Some(column.values(row)) else None)

  private def longValues(batch: ColumnBatch): Seq[Option[Long]] =
    val column = ColumnHash.int64At(batch, 0)
    (0 until batch.length).map(row => if (column.isValid(row)) Some(column.values(row)) else None)

  private def doubleBits(batch: ColumnBatch): Seq[Option[Long]] =
    val column = ColumnKernel.asFloat64(ColumnKernel.columnAt(batch, 0), 0)
    (0 until batch.length).map(row =>
      if (column.isValid(row)) Some(java.lang.Double.doubleToLongBits(column.values(row))) else None,
    )

  private def stringValues(batch: ColumnBatch): Seq[Option[String]] =
    ColumnKernel.columnAt(batch, 0) match
      case column: DictUtf8Column =>
        (0 until batch.length).map(row =>
          if (column.isValid(row)) Some(column.dictionary(column.codes(row))) else None,
        )
      case other => throw new IllegalArgumentException(s"expected DictUtf8Column, got $other")

  "DistinctKernel.ints" should "keep first-seen order, one null, across partitions" in {
    val batches = Vector(
      batchOf(Int32Column.fromNullable(Seq(Some(2), Some(1), None, Some(2)))),
      batchOf(Int32Column.fromNullable(Seq(Some(1), None, Some(3), Some(0)))),
    )
    DistinctKernel.ints(batches, 1).flatMap(intValues) shouldBe Seq(Some(2), Some(1), None, Some(3), Some(0))
    val partitioned = DistinctKernel.ints(batches, 3)
    partitioned.length shouldBe 3
    partitioned.flatMap(intValues).toSet shouldBe Set(Some(2), Some(1), None, Some(3), Some(0))
    partitioned.count(_.length == 0) shouldBe 0
  }

  it should "return empty batches for empty input" in {
    DistinctKernel.ints(Vector.empty, 2).map(_.length) shouldBe Vector(0, 0)
    DistinctKernel.ints(Vector(batchOf(Int32Column.fromNullable(Seq.empty))), 2).map(_.length) shouldBe Vector(0, 0)
  }

  "DistinctKernel.longs" should "dedupe across batches, keeping one null and zero" in {
    val batches = Vector(
      batchOf(Int64Column.fromNullable(Seq(Some(0L), Some(-1L), None))),
      batchOf(Int64Column.fromNullable(Seq(Some(0L), Some(Long.MinValue), None, Some(5L)))),
    )
    DistinctKernel.longs(batches, 1).flatMap(longValues) shouldBe
      Seq(Some(0L), Some(-1L), None, Some(Long.MinValue), Some(5L))
    DistinctKernel.longs(batches, 4).flatMap(longValues).toSet shouldBe
      Set(Some(0L), Some(-1L), None, Some(Long.MinValue), Some(5L))
  }

  "DistinctKernel.doubles" should "merge -0.0 into 0.0 and keep every NaN" in {
    val batches = Vector(
      batchOf(Float64Column.fromNullable(Seq(Some(0.0), Some(-0.0), Some(Double.NaN)))),
      batchOf(Float64Column.fromNullable(Seq(Some(Double.NaN), Some(1.5), None, Some(0.0)))),
    )
    val nanBits = java.lang.Double.doubleToLongBits(Double.NaN)
    DistinctKernel.doubles(batches, 1).flatMap(doubleBits) shouldBe
      Seq(Some(0L), Some(nanBits), Some(nanBits), Some(java.lang.Double.doubleToLongBits(1.5)), None)
    DistinctKernel.doubles(batches, 2).flatMap(doubleBits).count(_ == Some(nanBits)) shouldBe 2
  }

  "DistinctKernel.strings" should "dedupe across batches, keeping one null and the empty string" in {
    val batches = Vector(
      batchOf(DictUtf8Column.fromNullable(Seq(Some("b"), Some("a"), None))),
      batchOf(DictUtf8Column.fromNullable(Seq(Some("a"), Some(""), None, Some("b")))),
    )
    DistinctKernel.strings(batches, 1).flatMap(stringValues) shouldBe
      Seq(Some("b"), Some("a"), None, Some(""))
    DistinctKernel.strings(batches, 3).flatMap(stringValues).toSet shouldBe
      Set(Some("b"), Some("a"), None, Some(""))
  }

  it should "return partitions of empty string batches for empty input" in {
    DistinctKernel.strings(Vector.empty, 2).map(_.length) shouldBe Vector(0, 0)
    DistinctKernel.strings(Vector(batchOf(DictUtf8Column.fromNullable(Seq.empty))), 2).map(_.length) shouldBe Vector(0, 0)
  }
