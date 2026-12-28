package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.BatchColumns.{int32, int64}

/**
 * Assignment 772: the shared `ColumnPipeline` shells keep the three int joins, the long join, and
 * the shuffle-hash outer joins consistent with each other.
 */
class TestColumnPipelineShells_772 extends AnyFlatSpec with Matchers:

  private def triples(batches: Vector[ColumnBatch]): Seq[(Int, Int, Int)] =
    batches.flatMap { batch =>
      val keys = int32(batch, 0)
      val build = int32(batch, 1)
      val probe = int32(batch, 2)
      (0 until batch.length).map { row =>
        (keys.values(row), build.values(row), probe.values(row))
      }
    }

  private def longTriples(batches: Vector[ColumnBatch]): Seq[(Long, Long, Long)] =
    batches.flatMap { batch =>
      val keys = int64(batch, 0)
      val build = int64(batch, 1)
      val probe = int64(batch, 2)
      (0 until batch.length).map { row =>
        (keys.values(row), build.values(row), probe.values(row))
      }
    }

  private def optionalTriples(
      batches: Vector[ColumnBatch],
  ): Seq[(Option[Int], Option[Int], Boolean)] =
    batches.flatMap { batch =>
      val keys = int32(batch, 0)
      val left = int32(batch, 1)
      val right = int32(batch, 2)
      (0 until batch.length).map { row =>
        val key = if (keys.isValid(row)) Some(keys.values(row)) else None
        val value = if (left.isValid(row)) Some(left.values(row)) else None
        (key, value, right.isAbsent(row))
      }
    }

  private val build = Vector(
    BatchCodec.intPairs(Seq((1, 10), (1, 11), (4, 40))),
    BatchCodec.intPairs(Seq((2, 20), (Int.MinValue, 7))),
  )
  private val probe = Vector(
    BatchCodec.intPairs(Seq((1, 100), (3, 30))),
    BatchCodec.intPairs(Seq((2, 200), (1, 101), (Int.MinValue, 8))),
  )

  "innerJoin, countInner, and sumValuePair" should "agree through the shared exchange shell" in {
    val joined = triples(ColumnPipeline.innerJoin(build, probe, 4, parallelism = 2, batchSize = 2))
    ColumnPipeline.countInner(
      build,
      probe,
      4,
      parallelism = 2,
      batchSize = 2,
    ) shouldBe joined.size.toLong
    ColumnPipeline.sumValuePair(build, probe, 4, parallelism = 2, batchSize = 2) shouldBe
      joined.map { case (_, left, right) => left.toLong * 31 + right }.sum
    triples(
      ColumnPipeline.innerJoin(build, probe, 4, parallelism = 4, batchSize = 2),
    ).sorted shouldBe joined.sorted
  }

  it should "agree on empty and one-sided inputs" in {
    val empty = Vector(BatchCodec.intPairs(Seq.empty[(Int, Int)]))
    triples(
      ColumnPipeline.innerJoin(empty, probe, 4, parallelism = 2, batchSize = 2),
    ) shouldBe Seq.empty[(Int, Int, Int)]
    ColumnPipeline.countInner(empty, probe, 4, parallelism = 2, batchSize = 2) shouldBe 0L
    ColumnPipeline.sumValuePair(empty, probe, 4, parallelism = 2, batchSize = 2) shouldBe 0L
    ColumnPipeline.countInner(build, empty, 4, parallelism = 2, batchSize = 2) shouldBe 0L
  }

  "longInnerJoin" should "match the int join pattern for long keys and values" in {
    val longBuild = Vector(
      BatchCodec.longPairs(Seq((1L, 10L), (1L, 11L), (4L, 40L))),
      BatchCodec.longPairs(Seq((2L, 20L), (Long.MinValue, 7L))),
    )
    val longProbe = Vector(
      BatchCodec.longPairs(Seq((1L, 100L), (3L, 30L))),
      BatchCodec.longPairs(Seq((2L, 200L), (1L, 101L), (Long.MinValue, 8L))),
    )
    val parts =
      ColumnPipeline.longInnerJoin(longBuild, longProbe, 4, parallelism = 2, batchSize = 2)
    parts.length shouldBe 4
    longTriples(parts).sorted shouldBe Vector(
      (Long.MinValue, 7L, 8L),
      (1L, 10L, 100L),
      (1L, 10L, 101L),
      (1L, 11L, 100L),
      (1L, 11L, 101L),
      (2L, 20L, 200L),
    )
  }

  "sortMergeJoin" should "match the hash join as a multiset" in {
    triples(
      ColumnPipeline.sortMergeJoin(build, probe, 4, parallelism = 2, batchSize = 2),
    ).sorted shouldBe
      triples(ColumnPipeline.innerJoin(build, probe, 4, parallelism = 2, batchSize = 2)).sorted
  }

  "hashLeftOuterJoin" should "keep unmatched probe rows with the build value absent" in {
    val budget = EngineConfig.get.broadcastBuildBudgetBytes
    val parts = ColumnPipeline.hashLeftOuterJoin(
      probe,
      build,
      numPartitions = 4,
      parallelism = 2,
      batchSize = 2,
      budget,
    )
    parts.length shouldBe 4
    optionalTriples(parts).sorted shouldBe Vector(
      (Some(Int.MinValue), Some(8), false),
      (Some(1), Some(100), false),
      (Some(1), Some(100), false),
      (Some(1), Some(101), false),
      (Some(1), Some(101), false),
      (Some(2), Some(200), false),
      (Some(3), Some(30), true),
    )
  }

  "hashFullOuterJoin" should "emit unmatched rows from both sides" in {
    val budget = EngineConfig.get.broadcastBuildBudgetBytes
    val parts = ColumnPipeline.hashFullOuterJoin(
      probe,
      build,
      numPartitions = 4,
      parallelism = 2,
      batchSize = 2,
      budget,
    )
    parts.length shouldBe 4
    optionalTriples(parts).sorted shouldBe Vector(
      (Some(Int.MinValue), Some(8), false),
      (Some(1), Some(100), false),
      (Some(1), Some(100), false),
      (Some(1), Some(101), false),
      (Some(1), Some(101), false),
      (Some(2), Some(200), false),
      (Some(3), Some(30), true),
      (Some(4), None, false),
    )
  }
