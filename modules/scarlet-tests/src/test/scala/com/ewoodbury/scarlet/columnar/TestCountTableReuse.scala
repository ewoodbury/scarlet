package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/** A count table accumulates one batch, then forgets those keys before the next batch. */
class TestCountTableReuse extends AnyFlatSpec with Matchers:

  "FoldedCount" should "fold every morsel of one batch into a single table" in {
    HashCount.resetReuseForTest()
    val batch = BatchCodec.intPairs(Array(1, 2, 1, 2), Array(3, 4, 5, 6))
    val counted = HashCount.count(batch)

    counts(Vector(counted)) shouldBe Map(1 -> 2, 2 -> 2)
    HashCount.tablesAllocatedForTest shouldBe 1L
    HashCount.tablesReusedForTest shouldBe 0L
  }

  it should "clear the partial table between source batches" in {
    HashCount.resetReuseForTest()
    val first = BatchCodec.intPairs(Array(1, 1), Array(3, 4))
    val second = BatchCodec.intPairs(Array(1, 2), Array(5, 6))
    val counted =
      HashCount.byKey(Vector(first, second), numPartitions = 1, parallelism = 1, batchSize = 8)

    counts(counted) shouldBe Map(1 -> 3, 2 -> 1)
    HashCount.tablesAllocatedForTest shouldBe 1L
    HashCount.tablesReusedForTest should be > 0L
  }

  "HashCount" should "reuse one table across two batches and publish only the second" in {
    HashCount.resetReuseForTest()
    val first = counts(Vector(HashCount.count(BatchCodec.intPairs(Array(1, 1), Array(0, 0)))))
    val second = counts(Vector(HashCount.count(BatchCodec.intPairs(Array(2, 2), Array(0, 0)))))

    first shouldBe Map(1 -> 2)
    second shouldBe Map(2 -> 2)
    HashCount.tablesAllocatedForTest shouldBe 1L
    HashCount.tablesReusedForTest shouldBe 1L
  }

  private def counts(batches: Vector[ColumnBatch]): Map[Int, Int] =
    batches.flatMap(batch => BatchCodec.decodeIntPairs(batch)).toMap
