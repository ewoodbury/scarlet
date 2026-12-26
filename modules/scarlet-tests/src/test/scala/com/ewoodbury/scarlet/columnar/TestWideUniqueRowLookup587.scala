package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** Distinct / INTERSECT / EXCEPT over resolved batches, including empty batches in sequence. */
class TestWideUniqueRowLookup587 extends AnyFlatSpec with Matchers with ColumnKernelFixture:

  private def intsBatch(values: Array[Int], present: Array[Boolean] = Array.empty): ColumnBatch =
    val validity =
      if present.isEmpty then Validity.allValid(values.length)
      else Validity.packed(present)
    single(Int32Column.of(values, validity, values.length))

  private def emptyInts: ColumnBatch =
    single(Int32Column.of(Array.emptyIntArray, Validity.allValid(0), 0))

  private def floatsBatch(values: Array[Double]): ColumnBatch =
    single(Float64Column.of(values, Validity.allValid(values.length), values.length))

  "distinct" should "keep first-seen rows and treat null as equal to null" in {
    val batch = nullableInts(Array(1, 0, 2, 1, 0), Array(true, false, true, true, false))
    val result = WideUnique(Vector(batch))
    NullableCodec.decodeNullableInts(result) shouldBe Seq(Some(1), None, Some(2))
  }

  "distinct" should "deduplicate across batches, including an empty batch in sequence" in {
    val first = intsBatch(Array(1, 2, 3))
    val second = intsBatch(Array(3, 4, 1))
    val result = WideUnique(Vector(first, emptyInts, second))
    BatchCodec.decodeInts(result) shouldBe Seq(1, 2, 3, 4)
  }

  "distinct" should "deduplicate multi-column rows with nulls" in {
    val left = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Utf8Dict),
      Vector(
        Int32Column.of(Array(1, 1, 2, 1), Validity.allValid(4), 4),
        DictUtf8Column.of(
          Array("a", "b"),
          Array(0, 1, 0, 0),
          Validity.packed(Array(true, true, true, false)),
          4,
        ),
      ),
      4,
    )
    val result = WideUnique(Vector(left))
    result.length shouldBe 4
    int32At(result, 0).values.toSeq shouldBe Seq(1, 1, 2, 1)
    val text = utf8At(result, 1)
    (0 until result.length).map { row =>
      if text.isValid(row) then Some(text.dictionary(text.codes(row))) else None
    } shouldBe Seq(Some("a"), Some("b"), Some("a"), None)
  }

  "distinct" should "match NaN with NaN but keep -0.0 apart from 0.0" in {
    val result = WideUnique(Vector(floatsBatch(Array(Double.NaN, 0.0, -0.0, Double.NaN, 0.0))))
    BatchCodec.decodeFloat64s(result).map(java.lang.Double.doubleToRawLongBits) shouldBe Seq(
      java.lang.Double.doubleToRawLongBits(Double.NaN),
      java.lang.Double.doubleToRawLongBits(0.0),
      java.lang.Double.doubleToRawLongBits(-0.0),
    )
  }

  "distinct" should "keep decimals of different scales apart" in {
    val column = DecimalColumn.of(
      4,
      2,
      Array(150L, 150L, 15L),
      Validity.allValid(3),
      3,
    )
    val sameScale = WideUnique(Vector(single(column)))
    sameScale.length shouldBe 2
  }

  "distinct" should "match utf8 rows across different dictionaries" in {
    val first = BatchCodec.nullableStrings(Seq(Some("a"), Some("b")))
    val second = BatchCodec.nullableStrings(Seq(Some("b"), Some("c"), Some("a")))
    val result = WideUnique(Vector(first, second))
    NullableCodec.decodeNullableStrings(result) shouldBe Seq(Some("a"), Some("b"), Some("c"))
  }

  "intersect" should "keep first-seen left rows present on the right" in {
    val left = intsBatch(Array(1, 2, 2, 3, 4))
    val right = intsBatch(Array(2, 4, 4))
    val result = WideUnique.intersect(Vector(left), Vector(right), all = false)
    BatchCodec.decodeInts(result) shouldBe Seq(2, 4)
  }

  "except" should "keep first-seen left rows absent from the right" in {
    val left = intsBatch(Array(1, 2, 2, 3, 4))
    val right = intsBatch(Array(2, 4, 4))
    val result = WideUnique.except(Vector(left), Vector(right), all = false)
    BatchCodec.decodeInts(result) shouldBe Seq(1, 3)
  }

  "intersect and except with all" should "respect bag multiplicities" in {
    val left = intsBatch(Array(1, 2, 2, 2, 3))
    val right = intsBatch(Array(2, 2, 3))
    BatchCodec.decodeInts(WideUnique.intersect(Vector(left), Vector(right), all = true)) shouldBe
      Seq(2, 2, 3)
    BatchCodec.decodeInts(WideUnique.except(Vector(left), Vector(right), all = true)) shouldBe
      Seq(1, 2)
  }

  "set ops" should "handle empty sides and empty inputs" in {
    WideUnique(Vector(emptyInts)).length shouldBe 0
    WideUnique
      .intersect(Vector(intsBatch(Array(1))), Vector(emptyInts), all = false)
      .length shouldBe 0
    WideUnique.except(Vector(intsBatch(Array(1))), Vector(emptyInts), all = true).length shouldBe 1
  }

  "set ops" should "refuse missing batches with the original messages" in {
    the[IllegalArgumentException] thrownBy WideUnique(Seq.empty) should have message
      "requirement failed: distinct needs a batch"
    the[IllegalArgumentException] thrownBy WideUnique.intersect(
      Seq.empty,
      Vector(emptyInts),
      false,
    ) should
      have message "requirement failed: set op needs a left batch"
    the[IllegalArgumentException] thrownBy WideUnique.intersect(
      Vector(emptyInts),
      Seq.empty,
      false,
    ) should
      have message "requirement failed: set op needs a right batch"
  }
