package com.ewoodbury.scarlet.columnar

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.BatchColumns

/** Assignment 815: `ValueSort` reserves its order and gathered working set against the limit. */
class TestValueSortMemoryLimit815 extends AnyFunSuite with Matchers:

  private def longPairs(batches: Vector[ColumnBatch]): Seq[(Option[Long], Option[Long])] =
    batches.flatMap { batch =>
      val keys = BatchColumns.int64(batch, 0)
      val values = BatchColumns.int64(batch, 1)
      (0 until batch.length).map { row =>
        (
          if keys.isValid(row) then Some(keys.values(row)) else None,
          if values.isValid(row) then Some(values.values(row)) else None,
        )
      }
    }

  private def stringPairs(batches: Vector[ColumnBatch]): Seq[(Option[String], Option[Int])] =
    batches.flatMap { batch =>
      val keys = batch.columns.lift(0) match
        case Some(utf8: DictUtf8Column) => utf8
        case other => fail(s"expected a dictionary UTF-8 column, got $other")
      val values = BatchColumns.int32(batch, 1)
      (0 until batch.length).map { row =>
        (
          if keys.isValid(row) then Some(keys.dictionary(keys.codes(row))) else None,
          if values.isValid(row) then Some(values.values(row)) else None,
        )
      }
    }

  private val longInput = Vector(
    BatchCodec.longPairs(Seq((1L, 10L), (2L, 20L), (1L, 30L))),
    BatchCodec.longPairs(Seq((0L, 5L))),
  )

  private val longSorted = Seq(
    (Some(1L), Some(30L)),
    (Some(2L), Some(20L)),
    (Some(1L), Some(10L)),
    (Some(0L), Some(5L)),
  )

  private val stringInput = Vector(BatchCodec.stringIntPairs(Seq(("b", 2), ("a", 5), ("c", 5))))

  private val stringSorted = Seq(
    (Some("a"), Some(5)),
    (Some("c"), Some(5)),
    (Some("b"), Some(2)),
  )

  test("long and string value sorts match today with no limit") {
    longPairs(ValueSort.longPairs(longInput, 1)) shouldBe longSorted
    stringPairs(ValueSort.stringPairs(stringInput, 2)) shouldBe stringSorted
    ValueSort.heldBytesForTest shouldBe 0L
  }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def longErased(key: Any, value: Any): (Long, Long) =
    Tuple2(key, value).asInstanceOf[(Long, Long)]

  test("a null key orders as zero and a null value as zero, and both stay null") {
    val input = Vector(
      BatchCodec.longPairs(Seq(longErased(null, 7L), longErased(2L, 9L), longErased(3L, null))),
    )
    longPairs(ValueSort.longPairs(input, 2)) shouldBe Seq(
      (Some(2L), Some(9L)),
      (None, Some(7L)),
      (Some(3L), None),
    )
  }

  test("a 1-byte limit refuses both sorts and releases after the failure") {
    val longThrown = intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        val _ = ValueSort.longPairs(longInput, 1)
      }
    }
    longThrown.limitBytes shouldBe 1L
    ValueSort.heldBytesForTest shouldBe 0L
    val stringThrown = intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        val _ = ValueSort.stringPairs(stringInput, 1)
      }
    }
    stringThrown.limitBytes shouldBe 1L
    ValueSort.heldBytesForTest shouldBe 0L
  }

  test("a generous limit sorts the same and releases after success") {
    val sorted = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L << 40))) {
      longPairs(ValueSort.longPairs(longInput, 1))
    }
    sorted shouldBe longSorted
    ValueSort.heldBytesForTest shouldBe 0L
  }

  test("empty input succeeds under a 1-byte limit") {
    val longs = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      ValueSort.longPairs(Vector(BatchCodec.longPairs(Seq.empty[(Long, Long)])), 2)
    }
    longs.length shouldBe 2
    longs.forall(_.length == 0) shouldBe true
    val strings = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      ValueSort.stringPairs(Vector(BatchCodec.stringIntPairs(Seq.empty[(String, Int)])), 2)
    }
    strings.length shouldBe 2
    strings.forall(_.length == 0) shouldBe true
    ValueSort.heldBytesForTest shouldBe 0L
  }
