package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 868: `DenseSum.Accumulator.allocate` checks `range * BytesPerSlot` against
 * `memoryLimitBytes` with [[MemoryLimitCheck]] before sizing the slot arrays, once per allocation
 * (re-preparing the same width allocates nothing). A 1-byte limit refuses a fresh table, a
 * generous limit and no limit keep the same sums, and empty input never reaches `prepare`.
 */
final class TestDenseSumMemoryLimit868 extends AnyFlatSpec with Matchers:

  private def int32Of(batch: ColumnBatch, ordinal: Int): Int32Column =
    batch.columns.lift(ordinal) match
      case Some(column: Int32Column) => column
      case other => fail(s"expected an Int32 column, got $other")

  private def sumsOf(batch: ColumnBatch): Map[Int, Long] =
    (batch.columns.lift(0), batch.columns.lift(1)) match
      case (Some(keys: Int32Column), Some(sums: Int64Column)) =>
        (0 until batch.length).map(row => keys.values(row) -> sums.values(row)).toMap
      case other => fail(s"compact published $other")

  private def addTrusted(rows: Seq[(Int, Int)], range: Int): Map[Int, Long] =
    val batch = BatchCodec.intPairs(rows)
    val table = new DenseSum.Accumulator
    table.prepare(min = 0, range = range)
    table.addTrusted(int32Of(batch, 0), int32Of(batch, 1), start = 0, end = rows.length)
    sumsOf(table.compact())

  private val rows = Seq((0, 10), (3, 4), (3, 5), (1, -1), (0, 2))
  private val expected = Map(0 -> 12L, 3 -> 9L, 1 -> -1L)

  "a dense sum table under a 1-byte limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        new DenseSum.Accumulator().prepare(min = 0, range = 8)
      }
    }
  }

  it should "keep its sums with no limit and with a generous limit" in {
    addTrusted(rows, range = 8) shouldBe expected
    QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L << 40))) {
      addTrusted(rows, range = 8) shouldBe expected
    }
  }

  "re-preparing the same width" should "not allocate, so not throw under a 1-byte limit" in {
    val table = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L << 40))) {
      val prepared = new DenseSum.Accumulator
      prepared.prepare(min = 0, range = 8)
      prepared
    }
    QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      noException shouldBe thrownBy(table.prepare(min = 4, range = 8))
    }
  }

  "empty input" should "classify as Empty without allocating under a 1-byte limit" in {
    QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      DenseSum.classify(
        int32Of(BatchCodec.intPairs(Seq.empty[(Int, Int)]), 0),
        start = 0,
        length = 0,
        cap = DenseSum.cap(1),
      ) shouldBe DenseSum.Empty
    }
  }
