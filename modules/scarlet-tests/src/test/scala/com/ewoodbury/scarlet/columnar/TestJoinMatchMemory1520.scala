package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.MemoryScope

/**
 * Assignment 1520: the match arrays of the join writers reserve their bytes before they grow, so a
 * join with very many pairs fails with [[MemoryLimitExceededException]] instead of running out of
 * heap. Small joins are unchanged.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
class TestJoinMatchMemory1520 extends AnyFlatSpec with Matchers:

  private final class Memory(val limit: Long) extends MemoryScope:
    var used = 0L
    def free: Long = limit - used
    def reserve(bytes: Long): Long =
      if bytes > free then throw new MemoryLimitExceededException(limit, used + bytes)
      used += bytes
      used
    def release(bytes: Long): Long =
      used -= bytes
      used

  private def int64Column(values: Array[Long]): Int64Column =
    Int64Column.of(values, Validity.allValid(values.length), values.length)

  private def counted[T](limit: Long)(body: => T): T =
    MemoryScope.using(Some(new Memory(limit)))(body)

  "LongHashJoin.innerIndices" should "count every pair of a common key with no limit" in {
    val build = int64Column(Array.fill(200)(7L))
    val probe = int64Column(Array.fill(200)(7L))
    val (_, _, count) = LongHashJoin.innerIndices(build, probe)
    count shouldBe 200 * 200
  }

  it should "refuse a common key under a small limit instead of growing without bound" in {
    val build = int64Column(Array.fill(2000)(7L))
    val probe = int64Column(Array.fill(2000)(7L))
    val ex = intercept[MemoryLimitExceededException] {
      counted(1L << 20) { LongHashJoin.innerIndices(build, probe) }
    }
    ex.limitBytes shouldBe 1L << 20
  }

  it should "refuse wide keys under a small limit" in {
    val key = 1L << 40
    val build = int64Column(Array.fill(2000)(key))
    val probe = int64Column(Array.fill(2000)(key))
    intercept[MemoryLimitExceededException] {
      counted(1L << 20) { LongHashJoin.innerIndices(build, probe) }
    }
  }

  "LongHashJoin write" should "refuse a common key under a small limit" in {
    val table = LongHashJoin.buildOnce(int64Column(Array.fill(2000)(7L)))
    val values = int64Column(Array.tabulate(2000)(_.toLong))
    val probeBatch = new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(int64Column(Array.fill(2000)(7L)), values),
      2000,
    )
    intercept[MemoryLimitExceededException] {
      counted(1L << 20) {
        table.probeBatch(values, HashJoin.JoinSide(probeBatch, key = 0, value = 1))
      }
    }
  }

  "DecimalHashJoin" should "refuse a common key under a small limit" in {
    val keys = Array.fill(2000)(100L)
    val valid = Validity.allValid(2000)
    val build = DecimalColumn.of(10, 2, keys, valid, 2000)
    val table = DecimalHashJoin.buildOnce(build, int64Column(Array.tabulate(2000)(_.toLong)))
    intercept[MemoryLimitExceededException] {
      counted(1L << 20) {
        table.write(DecimalColumn.of(10, 2, keys, valid, 2000), int64Column(Array.fill(2000)(1L)))
      }
    }
  }

  "WideJoinMatches" should "refuse a common binary key under a small limit" in {
    val offsets = Array.tabulate(2001)(i => i)
    val bytes = Array.tabulate[Byte](2000)(_ => 1.toByte)
    val valid = Validity.allValid(2000)
    val column = BinaryColumn.of(offsets, bytes, valid, 2000)
    val batch = new ColumnBatch(Vector(LogicalType.Binary), Vector(column), 2000)
    intercept[MemoryLimitExceededException] {
      counted(1L << 20) { WideJoinMatches.binaryMatches(batch, batch, 0, 0) }
    }
  }

  it should "count every pair of a common uuid key with no limit" in {
    val batch = new ColumnBatch(
      Vector(LogicalType.Uuid),
      Vector(
        UuidColumn.of(Array.fill(200)(42L), Array.fill(200)(9L), Validity.allValid(200), 200),
      ),
      200,
    )
    val (_, _, count) = WideJoinMatches.uuidMatches(batch, batch, 0, 0)
    count shouldBe 200 * 200
  }
