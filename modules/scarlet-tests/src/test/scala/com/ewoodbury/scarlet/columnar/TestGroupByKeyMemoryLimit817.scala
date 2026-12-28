package com.ewoodbury.scarlet.columnar

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*

/**
 * Assignment 817: `GroupByKey` reserves its group tables and grouped outputs against the limit.
 */
class TestGroupByKeyMemoryLimit817 extends AnyFunSuite with Matchers:

  private val intBatch = BatchCodec.intPairs(Seq((1, 10), (2, 20), (1, 11)))

  private val longBatch = BatchCodec.longPairs(Seq((1L, 10L), (2L, 20L), (1L, 11L)))

  private def intLongBatch: ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(Array(1, 2, 1), Validity.allValid(3), 3),
        Int64Column.of(Array(10L, 20L, 11L), Validity.allValid(3), 3),
      ),
      3,
    )

  private def intRows(grouped: GroupedIntBatch): Seq[(Int, Seq[Int])] =
    grouped.rows.map { (key, values) => (key, values.toSeq) }

  private def longRows(grouped: GroupedLongBatch): Seq[(Long, Seq[Long])] =
    grouped.rows.map { (key, values) => (key, values.toSeq) }

  test("int, long, and int-long groups match today with no limit") {
    intRows(GroupByKey.group(intBatch)) shouldBe Seq((1, Seq(10, 11)), (2, Seq(20)))
    longRows(GroupByKey.groupLongs(longBatch)) shouldBe Seq((1L, Seq(10L, 11L)), (2L, Seq(20L)))
    val intLong = GroupByKey.groupIntLong(intLongBatch)
    intLong.keys.values.toSeq shouldBe Seq(1, 2)
    intLong.offsets.toSeq shouldBe Seq(0, 2, 3)
    intLong.values.values.toSeq shouldBe Seq(10L, 11L, 20L)
    GroupByKey.heldBytesForTest shouldBe 0L
  }

  test("the public int32 entry groups the same under a generous limit") {
    val parts = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L << 40))) {
      GroupByKey.int32(Vector(intBatch), partitions = 1, parallelism = 1)
    }
    parts.length shouldBe 1
    intRows(parts.headOption.getOrElse(fail("missing partition"))) shouldBe Seq(
      (1, Seq(10, 11)),
      (2, Seq(20)),
    )
    GroupByKey.heldBytesForTest shouldBe 0L
  }

  test("a 1-byte limit refuses every group shape and releases after the failure") {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        val _ = GroupByKey.group(intBatch)
      }
    }
    GroupByKey.heldBytesForTest shouldBe 0L
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        val _ = GroupByKey.groupLongs(longBatch)
      }
    }
    GroupByKey.heldBytesForTest shouldBe 0L
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        val _ = GroupByKey.groupIntLong(intLongBatch)
      }
    }
    GroupByKey.heldBytesForTest shouldBe 0L
  }

  test("a generous limit groups the same and releases after success") {
    val grouped = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L << 40))) {
      GroupByKey.group(intBatch)
    }
    intRows(grouped) shouldBe Seq((1, Seq(10, 11)), (2, Seq(20)))
    GroupByKey.heldBytesForTest shouldBe 0L
  }

  test("empty input succeeds under a 1-byte limit") {
    val emptyInt = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      GroupByKey.group(BatchCodec.intPairs(Seq.empty[(Int, Int)]))
    }
    emptyInt.groups shouldBe 0
    val emptyLong = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      GroupByKey.groupLongs(BatchCodec.longPairs(Seq.empty[(Long, Long)]))
    }
    emptyLong.groups shouldBe 0
    val emptyEntry = QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      GroupByKey.int32(Vector.empty, partitions = 3, parallelism = 1)
    }
    emptyEntry.length shouldBe 3
    emptyEntry.forall(_.groups == 0) shouldBe true
    GroupByKey.heldBytesForTest shouldBe 0L
  }
