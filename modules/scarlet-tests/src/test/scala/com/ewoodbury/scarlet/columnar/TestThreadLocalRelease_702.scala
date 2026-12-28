package com.ewoodbury.scarlet.columnar

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * 702: per-thread tables must not outlive a query. `DirectLongReduce.locals` was never released (a
 * pool thread kept its last buffer, up to the 4096-slot span cap); `HashAggregate`'s worker is
 * already dropped unconditionally by `GroupedSumKernel`/`MorselScheduler`, and `releaseOversized`
 * keeps a small table for the next range while dropping one past the cutoff. Parallelism 1 keeps
 * the work on this thread so retention is observable here.
 */
class TestThreadLocalRelease_702 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val keepAll: ColumnKernel.Int64Predicate = _ => true
  private val plus: LongHashReduce.LongBinOp = (left: Long, right: Long) => left + right
  private val steps = List(Selection.Step.Int64(0, keepAll), Selection.Step.Int64(1, keepAll))

  override def beforeEach(): Unit =
    DirectLongReduce.releaseWorkers()
    DirectLongReduce.resetPeakForTest()
    HashAggregate.releaseSumWorkers()

  override def afterEach(): Unit =
    DirectLongReduce.releaseWorkers()
    HashAggregate.releaseSumWorkers()

  "DirectLongReduce" should "drop a buffer past the retain cutoff after a wide segment" in {
    val span = 2048
    val rows = span * 4
    val reduced =
      reduce(dense(Array.tabulate(rows)(row => (row % span).toLong), Array.fill(rows)(1L)))
    decode(reduced) shouldBe (0L until span.toLong).map(key => (key, 4L)).toList
    DirectLongReduce.peakSlotsForTest shouldBe span
    DirectLongReduce.retainedSlotsForTest shouldBe 0
  }

  it should "keep a small buffer for reuse and give the same sums again" in {
    val span = 512
    val rows = span * 4
    val batch = dense(Array.tabulate(rows)(row => (row % span).toLong), Array.fill(rows)(1L))
    val first = reduce(batch)
    DirectLongReduce.retainedSlotsForTest shouldBe span
    val second = reduce(batch)
    decode(second) shouldBe decode(first)
    DirectLongReduce.hitsForTest shouldBe 2
  }

  it should "handle an empty input and a null key on the fallback path" in {
    FoldedLongReduce.reduce(Vector.empty, steps, 1, 1, 8192, plus).map(_.length) shouldBe List(0)
    val batch = sparse(
      Array(1L, 1L, 2L, 0L),
      Array(true, true, false, true),
      Array(10L, 20L, 30L, 40L),
      Array.fill(4)(true),
    )
    decode(reduce(batch)) shouldBe List((1L, 30L), (0L, 40L))
  }

  "HashAggregate" should "drop a sum worker past the cutoff and keep a small one" in {
    try
      val keys = Int32Column.of(Array.tabulate(70000)(identity), Validity.allValid(70000), 70000)
      val values = Int32Column.of(Array.fill(70000)(1), Validity.allValid(70000), 70000)
      val _ = HashAggregate.sumRange(keys, values, start = 0, length = 70000)
      HashAggregate.sumWorkerCapacity shouldBe (1 << 18)
      HashAggregate.releaseOversized()
      HashAggregate.sumWorkerCapacity shouldBe HashAggregate.SumTableStart
    finally HashAggregate.releaseSumWorkers()
    try
      val keys = Int32Column.of(Array.tabulate(20)(identity), Validity.allValid(20), 20)
      val values = Int32Column.of(Array.fill(20)(1), Validity.allValid(20), 20)
      val _ = HashAggregate.sumRange(keys, values, start = 0, length = 20)
      HashAggregate.sumWorkerCapacity shouldBe 64
      HashAggregate.releaseOversized()
      HashAggregate.sumWorkerCapacity shouldBe 64
    finally HashAggregate.releaseSumWorkers()
  }

  private def reduce(batch: ColumnBatch): Vector[ColumnBatch] =
    FoldedLongReduce.reduce(
      Vector(batch),
      steps,
      numPartitions = 1,
      parallelism = 1,
      batchSize = 8192,
      plus,
    )

  private def decode(batches: Vector[ColumnBatch]): List[(Long, Long)] =
    batches.flatMap(batch => BatchCodec.decodeLongPairs(batch)).toList

  private def dense(keys: Array[Long], values: Array[Long]): ColumnBatch =
    val rows = keys.length
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.of(keys, Validity.allValid(rows), rows),
        Int64Column.of(values, Validity.allValid(rows), rows),
      ),
      rows,
    )

  private def sparse(
      keys: Array[Long],
      keyPresent: Array[Boolean],
      values: Array[Long],
      valuePresent: Array[Boolean],
  ): ColumnBatch =
    val rows = keys.length
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.of(keys, Validity.pack(rows, row => keyPresent(row)), rows),
        Int64Column.of(values, Validity.pack(rows, row => valuePresent(row)), rows),
      ),
      rows,
    )
