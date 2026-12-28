package com.ewoodbury.scarlet.columnar

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.execution.BatchColumns

/**
 * Assignment 819: the shared `fillInto` loop fills int, long, bool, and double iterables. Inputs
 * are `List`s so the fill path runs, not the `ArraySeq` copy path.
 */
class TestBatchCodecPartsFillTwins819 extends AnyFunSuite with Matchers:

  private def intValues(batch: ColumnBatch): Seq[Int] =
    BatchColumns.int32(batch, 0).values.toList

  private def longValues(batch: ColumnBatch): Seq[Long] =
    BatchColumns.int64(batch, 0).values.toList

  private def doubleValues(batch: ColumnBatch): Seq[Double] =
    batch.columns.lift(0) match
      case Some(column: Float64Column) => column.values.toList
      case other => fail(s"expected a Float64 column, got $other")

  private def boolBytes(batch: ColumnBatch): Seq[Byte] =
    batch.columns.lift(0) match
      case Some(column: BoolColumn) => column.values.toList
      case other => fail(s"expected a Bool column, got $other")

  test("fillInts, fillLongs, fillBoolBytes, and fillDoubles agree with the old arrays") {
    intValues(BatchCodec.ints(List(3, -1, 0, Int.MaxValue, Int.MinValue))) shouldBe Seq(
      3,
      -1,
      0,
      Int.MaxValue,
      Int.MinValue,
    )
    longValues(BatchCodec.longs(List(3L, -1L, 0L, Long.MaxValue, Long.MinValue))) shouldBe Seq(
      3L,
      -1L,
      0L,
      Long.MaxValue,
      Long.MinValue,
    )
    doubleValues(BatchCodec.float64s(List(1.5, -0.25, 0.0, Double.PositiveInfinity))) shouldBe
      Seq(1.5, -0.25, 0.0, Double.PositiveInfinity)
    doubleValues(BatchCodec.float64s(List(Double.NaN))).length shouldBe 1
    boolBytes(BatchCodec.bools(List(true, false, true, false))) shouldBe
      Seq(1.toByte, 0.toByte, 1.toByte, 0.toByte)
  }

  test("empty iterables fill empty columns") {
    intValues(BatchCodec.ints(List.empty[Int])) shouldBe Seq.empty[Int]
    longValues(BatchCodec.longs(List.empty[Long])) shouldBe Seq.empty[Long]
    doubleValues(BatchCodec.float64s(List.empty[Double])) shouldBe Seq.empty[Double]
    boolBytes(BatchCodec.bools(List.empty[Boolean])) shouldBe Seq.empty[Byte]
    BatchCodec.ints(List.empty[Int]).length shouldBe 0
    BatchCodec.longs(List.empty[Long]).length shouldBe 0
    BatchCodec.float64s(List.empty[Double]).length shouldBe 0
    BatchCodec.bools(List.empty[Boolean]).length shouldBe 0
  }

  test("a longer fill keeps order and duplicates") {
    val ints = (0 until 100).flatMap(key => List(key, key)).toList
    intValues(BatchCodec.ints(ints)) shouldBe ints
    val bools = List.fill(50)(true) ++ List.fill(50)(false)
    boolBytes(BatchCodec.bools(bools)) shouldBe (List.fill(50)(1.toByte) ++ List.fill(50)(
      0.toByte,
    ))
  }
