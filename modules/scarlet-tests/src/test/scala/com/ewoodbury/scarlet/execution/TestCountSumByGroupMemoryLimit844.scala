package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 844: `CountSumByGroup`'s staged paths reserve their key tables against the query's
 * memory account. The small inputs below stay under the fused threshold, so the staged
 * `chunkedEmit` and string partial/merge paths run. With no limit the folds are unchanged; a
 * 1-byte limit fails with [[MemoryLimitExceededException]] and an empty input estimates zero, so
 * it succeeds under any limit.
 */
class TestCountSumByGroupMemoryLimit844
    extends AnyFlatSpec
    with Matchers
    with ColumnarExecLifecycle:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private def collectLimited[K](
      data: Dataset[(K, Int, Long)],
      options: QueryOptions,
  ): Map[K, (Int, Long)] =
    Map.from(
      DatasetPlans(data.plan)
        .collect(options)
        .iterator
        .map(row => (row._1, (row._2, row._3))),
    )

  "the staged int count-sum" should "fold with no limit and with a generous limit" in {
    val data = DatasetPlans.ofIntPairs(Array(1, 2, 1, 2, 3), Array(10, 20, 30, 40, 50), 2)
    collectLimited(data.countSumByKey, QueryOptions()) shouldBe Map(
      1 -> (2, 40L),
      2 -> (2, 60L),
      3 -> (1, 50L),
    )
    collectLimited(data.countSumByKey, generous) shouldBe Map(
      1 -> (2, 40L),
      2 -> (2, 60L),
      3 -> (1, 50L),
    )
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val data = DatasetPlans.ofIntPairs(Array(1, 2, 1, 2, 3), Array(10, 20, 30, 40, 50), 2)
    val thrown = intercept[MemoryLimitExceededException] {
      val _ = collectLimited(data.countSumByKey, tiny)
    }
    thrown.limitBytes shouldBe 1L
  }

  "the staged long count-sum" should "fold with no limit and with a generous limit" in {
    val data = DatasetPlans.ofLongPairs(Array(1L, 0L, 1L, -2L, 0L), Array(4L, 1L, 5L, 3L, -1L), 3)
    collectLimited(data.countSumByLongKey, QueryOptions()) shouldBe Map(
      1L -> (2, 9L),
      0L -> (2, 0L),
      -2L -> (1, 3L),
    )
    collectLimited(data.countSumByLongKey, generous) shouldBe Map(
      1L -> (2, 9L),
      0L -> (2, 0L),
      -2L -> (1, 3L),
    )
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val data = DatasetPlans.ofLongPairs(Array(1L, 0L, 1L, -2L, 0L), Array(4L, 1L, 5L, 3L, -1L), 3)
    intercept[MemoryLimitExceededException] {
      val _ = collectLimited(data.countSumByLongKey, tiny)
    }
  }

  "the staged int-long count-sum" should "fold with no limit and with a generous limit" in {
    val data =
      DatasetPlans
        .ofIntPairs(Array(1, 2, 1), Array(10, 20, 30), 2)
        .mapValues((value: Int) => value.toLong)
    collectLimited(data.countSumByIntLongKey, QueryOptions()) shouldBe Map(
      1 -> (2, 40L),
      2 -> (1, 20L),
    )
    collectLimited(data.countSumByIntLongKey, generous) shouldBe Map(
      1 -> (2, 40L),
      2 -> (1, 20L),
    )
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val data =
      DatasetPlans
        .ofIntPairs(Array(1, 2, 1), Array(10, 20, 30), 2)
        .mapValues((value: Int) => value.toLong)
    intercept[MemoryLimitExceededException] {
      val _ = collectLimited(data.countSumByIntLongKey, tiny)
    }
  }

  "the staged string count-sum" should "fold with no limit and with a generous limit" in {
    val data = DatasetPlans.fromIterable(
      Seq(
        stringPair("a", Integer.valueOf(3)),
        stringPair("a", Integer.valueOf(4)),
        stringPair("", Integer.valueOf(5)),
        stringPair("b", Integer.valueOf(1)),
      ),
      3,
    )
    collectLimited(data.countSumByStringKey, QueryOptions()) shouldBe Map(
      "a" -> (2, 7L),
      "" -> (1, 5L),
      "b" -> (1, 1L),
    )
    collectLimited(data.countSumByStringKey, generous) shouldBe Map(
      "a" -> (2, 7L),
      "" -> (1, 5L),
      "b" -> (1, 1L),
    )
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val data = DatasetPlans.fromIterable(
      Seq(
        stringPair("a", Integer.valueOf(3)),
        stringPair("a", Integer.valueOf(4)),
        stringPair("", Integer.valueOf(5)),
        stringPair("b", Integer.valueOf(1)),
      ),
      3,
    )
    intercept[MemoryLimitExceededException] {
      val _ = collectLimited(data.countSumByStringKey, tiny)
    }
  }

  "an empty count-sum" should "succeed under a 1-byte limit on every staged path" in {
    val emptyInt = DatasetPlans.ofIntPairs(Array.emptyIntArray, Array.emptyIntArray, 2)
    collectLimited(emptyInt.countSumByKey, tiny) shouldBe Map.empty[Int, (Int, Long)]
    val emptyLong = DatasetPlans.ofLongPairs(Array.emptyLongArray, Array.emptyLongArray, 2)
    collectLimited(emptyLong.countSumByLongKey, tiny) shouldBe Map.empty[Long, (Int, Long)]
    val emptyIntLong =
      DatasetPlans
        .ofIntPairs(Array.emptyIntArray, Array.emptyIntArray, 2)
        .mapValues((value: Int) => value.toLong)
    collectLimited(emptyIntLong.countSumByIntLongKey, tiny) shouldBe Map.empty[Int, (Int, Long)]
    val emptyString = DatasetPlans.fromIterable(Seq.empty[(String, Int)], 3)
    collectLimited(emptyString.countSumByStringKey, tiny) shouldBe Map.empty[String, (Int, Long)]
  }

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Null"))
  private def stringPair(key: String, value: java.lang.Integer): (String, Int) =
    Tuple2(key, value).asInstanceOf[(String, Int)]
