package com.ewoodbury.scarlet.columnar

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 867: `LongHashReduce` bounds its hash-table slot arrays against
 * `QueryOptions.current.memoryLimitBytes` before allocating (and before growing), and
 * `DirectLongReduce` bounds its dense buffer the same way. A 1-byte limit refuses a non-empty
 * reduce; a generous limit and no limit return the same pairs; empty input never borrows.
 */
class TestLongHashReduceMemoryLimit867 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val plus: LongHashReduce.LongBinOp = (left, right) => left + right
  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  override def beforeEach(): Unit =
    LongHashReduce.resetReuseForTest()

  private def batch = new ColumnBatch(
    Vector(LogicalType.Int64, LogicalType.Int64),
    Vector(
      Int64Column.of(Array(1L, 1L, 2L), Validity.allValid(3), 3),
      Int64Column.of(Array(10L, 20L, 3L), Validity.allValid(3), 3),
    ),
    3,
  )

  private def emptyBatch = new ColumnBatch(
    Vector(LogicalType.Int64, LogicalType.Int64),
    Vector(
      Int64Column.of(Array.empty[Long], Validity.allValid(0), 0),
      Int64Column.of(Array.empty[Long], Validity.allValid(0), 0),
    ),
    0,
  )

  "a non-empty int64 reduce" should "keep the same pairs under a generous limit and with no limit" in {
    val expected = BatchCodec.decodeLongPairs(LongHashReduce.int64(batch, 0, 1, plus))
    BatchCodec.decodeLongPairs(
      QueryOptions.using(generous)(LongHashReduce.int64(batch, 0, 1, plus)),
    ) shouldBe expected
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy
      QueryOptions.using(tiny)(LongHashReduce.int64(batch, 0, 1, plus))
  }

  "empty input" should "reduce under a 1-byte limit" in {
    QueryOptions.using(tiny)(LongHashReduce.int64(emptyBatch, 0, 1, plus)).length shouldBe 0
  }
