package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * The base-zero arm of [[DenseSum.Accumulator.addTrusted]] unrolls four keys per step and runs a
 * one-key tail, because the next key's slot does not depend on this sum. The coverage-gap survey
 * (2026-12-12) found the arm never runs: `HashAggregate.indexSumRange` routes a zero-origin scan
 * to `addPresentZero`, so only the offset-base loop was exercised. These call `addTrusted`
 * directly with a zero origin and pin the unrolled loop, its tail, the slice edges, and Int
 * extremes through a long sum.
 */
final class TestDenseSumBaseZero extends AnyFlatSpec with Matchers:

  private def int32Of(batch: ColumnBatch, ordinal: Int): Int32Column =
    batch.columns.lift(ordinal) match
      case Some(column: Int32Column) => column
      case other => fail(s"expected an Int32 column, got $other")

  private def sumsOf(batch: ColumnBatch): Map[Int, Long] =
    (batch.columns.lift(0), batch.columns.lift(1)) match
      case (Some(keys: Int32Column), Some(sums: Int64Column)) =>
        (0 until batch.length).map(row => keys.values(row) -> sums.values(row)).toMap
      case other => fail(s"compact published $other")

  private def addTrusted(rows: Seq[(Int, Int)], start: Int, end: Int, range: Int): Map[Int, Long] =
    val batch = BatchCodec.intPairs(rows)
    val table = new DenseSum.Accumulator
    table.prepare(min = 0, range = range)
    table.addTrusted(int32Of(batch, 0), int32Of(batch, 1), start = start, end = end)
    sumsOf(table.compact())

  "addTrusted" should "run four-row groups and a tail from a zero origin" in {
    val rows = Seq(
      (0, Int.MaxValue),
      (3, Int.MinValue),
      (3, 4),
      (7, 5),
      (1, -1),
      (0, 2),
    )

    // Rows 0-3 run unrolled, rows 4-5 in the tail. The extremes only add up as longs.
    addTrusted(rows, start = 0, end = rows.length, range = 8) shouldBe Map(
      0 -> (Int.MaxValue.toLong + 2L),
      3 -> (Int.MinValue.toLong + 4L),
      7 -> 5L,
      1 -> -1L,
    )
  }

  it should "count only the rows inside the slice" in {
    val rows = Seq(
      (0, 999),
      (1, 888),
      (0, 1),
      (7, 2),
      (7, 3),
      (2, 4),
      (0, 777),
      (7, 666),
    )

    // The slice is rows 2-5. The decoys before and after it, including key 1, must not count.
    addTrusted(rows, start = 2, end = 6, range = 8) shouldBe Map(0 -> 1L, 7 -> 5L, 2 -> 4L)
  }

  it should "run a slice of exactly one group and one row past it" in {
    val exact = Seq((0, 10), (1, 20), (2, 30), (3, 40))
    addTrusted(exact, start = 0, end = exact.length, range = 4) shouldBe
      Map(0 -> 10L, 1 -> 20L, 2 -> 30L, 3 -> 40L)

    val spilled = exact :+ (4, 50)
    addTrusted(spilled, start = 0, end = spilled.length, range = 5) shouldBe
      Map(0 -> 10L, 1 -> 20L, 2 -> 30L, 3 -> 40L, 4 -> 50L)
  }

  it should "reject a base-0 key outside the window" in {
    val table = new DenseSum.Accumulator
    table.prepare(min = 0, range = 4)
    val batch = BatchCodec.intPairs(Seq((0, 1), (4, 2)))

    // Key 0 lands in its slot; key 4 is past the window and fails the scan.
    val thrown = intercept[IllegalStateException] {
      table.addTrusted(int32Of(batch, 0), int32Of(batch, 1), start = 0, end = batch.length)
    }
    thrown.getMessage should include("dense window")
  }
