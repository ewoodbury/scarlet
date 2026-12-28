package com.ewoodbury.scarlet.columnar

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.BatchColumns

/**
 * Assignment 816: `IntLongSort` reserves its ref array and gathered working set against the limit.
 */
class TestIntLongSortMemoryLimit816 extends AnyFunSuite with Matchers:

  private def batch(
      keys: Array[Int],
      keyPresent: Int => Boolean,
      values: Array[Long],
      valuePresent: Int => Boolean,
  ): ColumnBatch =
    val n = keys.length
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(keys, Validity.pack(n, keyPresent), n),
        Int64Column.of(values, Validity.pack(n, valuePresent), n),
      ),
      n,
    )

  private def presentAll: Int => Boolean = _ => true

  private def pairs(batches: Vector[ColumnBatch]): Seq[(Option[Int], Option[Long])] =
    batches.flatMap { batch =>
      val keys = BatchColumns.int32(batch, 0)
      val values = BatchColumns.int64(batch, 1)
      (0 until batch.length).map { row =>
        (
          if keys.isValid(row) then Some(keys.values(row)) else None,
          if values.isValid(row) then Some(values.values(row)) else None,
        )
      }
    }

  private val input = Vector(
    batch(Array(2, 1, 2), presentAll, Array(10L, 30L, 20L), presentAll),
    batch(Array(0), presentAll, Array(5L), presentAll),
  )

  private val byKeySorted = Seq(
    (Some(0), Some(5L)),
    (Some(1), Some(30L)),
    (Some(2), Some(10L)),
    (Some(2), Some(20L)),
  )

  private val byValueSorted = Seq(
    (Some(1), Some(30L)),
    (Some(2), Some(20L)),
    (Some(2), Some(10L)),
    (Some(0), Some(5L)),
  )

  test("sort by key and by value descending match today with no limit") {
    pairs(IntLongSort.byKey(input, 2)) shouldBe byKeySorted
    pairs(IntLongSort.byValueDesc(input, 2)) shouldBe byValueSorted
    IntLongSort.heldBytesForTest shouldBe 0L
  }

  test("a null key orders as zero and a null value as zero, and both stay null") {
    val nulls = Vector(
      batch(
        Array(2, 0, 1),
        row => row != 1,
        Array(9L, 7L, 0L),
        row => row != 2,
      ),
    )
    pairs(IntLongSort.byKey(nulls, 1)) shouldBe Seq(
      (None, Some(7L)),
      (Some(1), None),
      (Some(2), Some(9L)),
    )
    pairs(IntLongSort.byValueDesc(nulls, 1)) shouldBe Seq(
      (Some(2), Some(9L)),
      (None, Some(7L)),
      (Some(1), None),
    )
  }

  test("a 1-byte limit refuses both sorts and releases after the failure") {
    val keyThrown = intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        val _ = IntLongSort.byKey(input, 1)
      }
    }
    keyThrown.limitBytes shouldBe 1L
    IntLongSort.heldBytesForTest shouldBe 0L
    val valueThrown = intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        val _ = IntLongSort.byValueDesc(input, 1)
      }
    }
    valueThrown.limitBytes shouldBe 1L
    IntLongSort.heldBytesForTest shouldBe 0L
  }

  test("a generous limit sorts the same and releases after success") {
    val sorted = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L << 40))) {
      pairs(IntLongSort.byValueDesc(input, 2))
    }
    sorted shouldBe byValueSorted
    IntLongSort.heldBytesForTest shouldBe 0L
  }

  test("empty input succeeds under a 1-byte limit") {
    val empty = Vector(batch(Array.empty[Int], presentAll, Array.empty[Long], presentAll))
    val keys = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      IntLongSort.byKey(empty, 2)
    }
    keys.length shouldBe 2
    keys.forall(_.length == 0) shouldBe true
    val values = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      IntLongSort.byValueDesc(empty, 2)
    }
    values.length shouldBe 2
    values.forall(_.length == 0) shouldBe true
    IntLongSort.heldBytesForTest shouldBe 0L
  }
