package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}
import com.ewoodbury.scarlet.execution.SuiteFixtures.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Assignment 769: typed int and long key sorts reserve their working set against the active
 * query's memory account. With spilling off, a `memoryLimitBytes` of 1 byte fails with
 * [[MemoryLimitExceededException]] instead of growing without bound; with no limit or a generous
 * one, results match the sort's order. The caller reserves nothing for the live input, so the sort
 * reserves the input or survivors, the sorted copy, and the split copies itself.
 */
class TestTypedSortMemoryLimit769
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  private val partitions = 4
  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(originalConf.copy(columnarExecution = true, spillEnabled = false))
    ScarletRuntime.get.shuffle.clear()

  private def collect[A](
      dataset: com.ewoodbury.scarlet.api.Dataset[A],
      options: QueryOptions = QueryOptions(),
  ): Seq[A] =
    ScarletRuntime.get.shuffle.clear()
    dataset.collect(options).toSeq

  private def intSource = DatasetPlans.ofIntPairs(
    Array(3, -1, 3, 0, Int.MinValue, 2, -1, 8),
    Array(1, 2, 3, 4, 5, 6, 7, 8),
    partitions,
  )

  private def longSource = DatasetPlans.ofLongPairs(
    Array(3L, -4L, Long.MinValue, 3L, 0L, -4L, Long.MaxValue, 1L),
    Array(10L, 20L, 30L, 11L, 40L, 21L, 50L, 60L),
    partitions,
  )

  "an unselected int sort" should "match the oracle with no limit and a generous limit, and fail at 1 byte" in {
    val sorted = intSource.sortByIntKey
    val expected = Array(3, -1, 3, 0, Int.MinValue, 2, -1, 8)
      .zip(Array(1, 2, 3, 4, 5, 6, 7, 8))
      .sortBy(_._1)
      .toSeq

    collect(sorted) shouldBe expected
    collect(sorted, generous) shouldBe expected
    val thrown = intercept[MemoryLimitExceededException] { collect(sorted, tiny) }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
    // The failed reservation releases, so a later collect still works.
    collect(sorted, generous) shouldBe expected
  }

  "an unselected long sort" should "match the oracle with no limit and a generous limit, and fail at 1 byte" in {
    val sorted = longSource.sortByLongKey
    val expected = Array(3L, -4L, Long.MinValue, 3L, 0L, -4L, Long.MaxValue, 1L)
      .zip(Array(10L, 20L, 30L, 11L, 40L, 21L, 50L, 60L))
      .sortBy(_._1)(using Ordering.Long)
      .toSeq

    collect(sorted) shouldBe expected
    collect(sorted, generous) shouldBe expected
    val thrown = intercept[MemoryLimitExceededException] { collect(sorted, tiny) }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
    collect(sorted, generous) shouldBe expected
  }

  "a selected int sort" should "match the oracle with no limit and a generous limit, and fail at 1 byte" in {
    val sorted = intSource
      .filterKeys((key: Int) => key > 0)
      .filterValues((value: Int) => value > 3)
      .sortByIntKey
    val kept = Array(2, 8).zip(Array(6, 8)).sortBy(_._1).toSeq

    collect(sorted) shouldBe kept
    collect(sorted, generous) shouldBe kept
    val thrown = intercept[MemoryLimitExceededException] { collect(sorted, tiny) }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
  }

  "a selected long sort" should "match the oracle with no limit and a generous limit, and fail at 1 byte" in {
    val sorted = longSource.filterKeys[Long, Long]((key: Long) => key > 0L).sortByLongKey
    val kept = Array(1L, 3L, 3L, Long.MaxValue)
      .zip(Array(60L, 10L, 11L, 50L))
      .sortBy(_._1)(using Ordering.Long)
      .toSeq

    collect(sorted) shouldBe kept
    collect(sorted, generous) shouldBe kept
    val thrown = intercept[MemoryLimitExceededException] { collect(sorted, tiny) }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
  }

  "an empty sort" should "stay empty with no limit, a generous limit, and a 1-byte limit" in {
    val ints = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], partitions).sortByIntKey
    val longs =
      DatasetPlans.ofLongPairs(Array.empty[Long], Array.empty[Long], partitions).sortByLongKey

    collect(ints) shouldBe Seq.empty[(Int, Int)]
    collect(ints, generous) shouldBe Seq.empty[(Int, Int)]
    collect(ints, tiny) shouldBe Seq.empty[(Int, Int)]
    collect(longs) shouldBe Seq.empty[(Long, Long)]
    collect(longs, generous) shouldBe Seq.empty[(Long, Long)]
    collect(longs, tiny) shouldBe Seq.empty[(Long, Long)]
  }

  "a sort with null keys" should "keep nulls and match the oracle, and fail at 1 byte" in {
    val ints = Seq(
      intPair(boxedInt(1), boxedInt(10)),
      intPair(noInt, boxedInt(99)),
      intPair(boxedInt(-5), boxedInt(3)),
      intPair(boxedInt(0), boxedInt(7)),
      intPair(noInt, boxedInt(98)),
    )
    val longs = Seq(
      longPair(boxedLong(1L), boxedLong(10L)),
      longPair(noLong, boxedLong(99L)),
      longPair(boxedLong(Long.MinValue), boxedLong(1L)),
      longPair(boxedLong(0L), boxedLong(7L)),
      longPair(noLong, boxedLong(98L)),
    )
    val intSorted = DatasetPlans.fromIterable(ints, partitions).sortByIntKey
    val longSorted = DatasetPlans.fromIterable(longs, partitions).sortByLongKey

    collect(intSorted) shouldBe ints.sortBy(_._1)
    collect(intSorted, generous) shouldBe ints.sortBy(_._1)
    collect(longSorted) shouldBe longs.sortBy(_._1)(using Ordering.Long)
    collect(longSorted, generous) shouldBe longs.sortBy(_._1)(using Ordering.Long)
    intercept[MemoryLimitExceededException] { collect(intSorted, tiny) }
    intercept[MemoryLimitExceededException] { collect(longSorted, tiny) }
  }
