package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}
import com.ewoodbury.scarlet.execution.SuiteFixtures.nullKeys

/**
 * Assignment 770: the typed int-long count, reduce, and group kernels, plus the scalar
 * `groupByKey` count and the distinct-key count, reserve their retained working set against the
 * query's memory account once per call. With no limit the results are unchanged; a one-byte limit
 * with spilling off fails with [[MemoryLimitExceededException]] naming the limit instead of
 * spilling or falling back; a generous limit succeeds; and a failed call releases its reservation,
 * so the same plan runs again afterwards.
 */
class TestTypedAggregateMemoryLimit770
    extends AnyFlatSpec
    with Matchers
    with SingleThreadColumnarLifecycle:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private def shouldNameLimit(ex: MemoryLimitExceededException): Unit =
    ex.limitBytes shouldBe 1L
    ex.getMessage should include("limit is 1 bytes")

  private def widened =
    DatasetPlans
      .ofIntPairs(Array(1, 1, 2), Array(10, 20, 30), 2)
      .mapValues((value: Int) => value.toLong)

  "an int-long countByKey" should "match today with no limit and with a generous limit" in {
    val counted = widened.countByKey
    val expected = Seq((1, 2), (2, 1))
    counted.collect().toSeq.sortBy(_._1) shouldBe expected
    counted.collect(generous).toSeq.sortBy(_._1) shouldBe expected
  }

  it should "fail under a one-byte limit, naming the limit, and release afterwards" in {
    val counted = widened.countByKey
    val ex = intercept[MemoryLimitExceededException] {
      counted.collect(tiny)
    }
    shouldNameLimit(ex)
    counted.collect().toSeq.sortBy(_._1) shouldBe Seq((1, 2), (2, 1))
  }

  it should "drop null keys with no limit" in {
    nullKeys
      .mapValues((value: Int) => value.toLong)
      .countByKey
      .collect()
      .toSeq
      .sortBy(_._1) shouldBe
      Seq((1, 2), (2, 2))
  }

  it should "count an empty input with no limit and a generous limit" in {
    val counted =
      DatasetPlans
        .ofIntPairs(Array.emptyIntArray, Array.emptyIntArray, 1)
        .mapValues((value: Int) => value.toLong)
        .countByKey
    counted.collect().toSeq shouldBe Seq[(Int, Long)]()
    counted.collect(generous).toSeq shouldBe Seq[(Int, Long)]()
  }

  "an int-long reduceByKey sum" should "match today with no limit and with a generous limit" in {
    val added = DatasetPlans
      .ofIntPairs(Array(1, 2, 1, 3), Array(10, 4, 5, 7), 2)
      .mapValues((value: Int) => value.toLong)
      .reduceByKey[Int, Long]((left: Long, right: Long) => left + right)
    val expected = Seq((1, 15L), (2, 4L), (3, 7L))
    added.collect().toSeq.sortBy(_._1) shouldBe expected
    added.collect(generous).toSeq.sortBy(_._1) shouldBe expected
  }

  it should "fail under a one-byte limit, naming the limit, and release afterwards" in {
    val added = DatasetPlans
      .ofIntPairs(Array(1, 2, 1, 3), Array(10, 4, 5, 7), 2)
      .mapValues((value: Int) => value.toLong)
      .reduceByKey[Int, Long]((left: Long, right: Long) => left + right)
    val ex = intercept[MemoryLimitExceededException] {
      added.collect(tiny)
    }
    shouldNameLimit(ex)
    added.collect().toSeq.sortBy(_._1) shouldBe Seq((1, 15L), (2, 4L), (3, 7L))
  }

  it should "drop null keys with no limit" in {
    nullKeys
      .mapValues((value: Int) => value.toLong)
      .reduceByKey[Int, Long]((left: Long, right: Long) => left + right)
      .collect()
      .toSeq
      .sortBy(_._1) shouldBe Seq((1, 9L), (2, 13L))
  }

  "an int-long groupByKey" should "match today with no limit and with a generous limit" in {
    def shown(rows: Iterable[(Int, Iterable[Long])]): Seq[(Int, List[String])] =
      rows.toSeq.sortBy(_._1).map { case (key, values) =>
        (key, values.toList.map(String.valueOf))
      }
    val grouped = widened.groupByKey
    val expected = Seq((1, List("10", "20")), (2, List("30")))
    shown(grouped.collect()) shouldBe expected
    shown(grouped.collect(generous)) shouldBe expected
  }

  it should "fail under a one-byte limit, naming the limit, and release afterwards" in {
    val grouped = widened.groupByKey
    val ex = intercept[MemoryLimitExceededException] {
      grouped.collect(tiny)
    }
    shouldNameLimit(ex)
    grouped.collect().toSeq.sortBy(_._1).map(_._1) shouldBe Seq(1, 2)
  }

  it should "drop null keys with no limit" in {
    val grouped = nullKeys.mapValues((value: Int) => value.toLong).groupByKey
    grouped.collect().toSeq.sortBy(_._1).map(_._1) shouldBe Seq(1, 2)
  }

  "a scalar groupByKey count" should "match today with no limit and with a generous limit" in {
    val grouped = widened.groupByKey
    grouped.count() shouldBe 2L
    grouped.count(generous) shouldBe 2L
  }

  it should "fail under a one-byte limit, naming the limit, and release afterwards" in {
    val grouped = widened.groupByKey
    val ex = intercept[MemoryLimitExceededException] {
      grouped.count(tiny)
    }
    shouldNameLimit(ex)
    grouped.count() shouldBe 2L
  }

  it should "count an empty input with no limit" in {
    DatasetPlans
      .ofIntPairs(Array.emptyIntArray, Array.emptyIntArray, 1)
      .mapValues((value: Int) => value.toLong)
      .groupByKey
      .count() shouldBe 0L
  }

  "a distinct-key count over a filter stack" should "match today with no limit and a generous limit" in {
    val distinct = distinctOf
    distinct.count() shouldBe 4L
    distinct.count(generous) shouldBe 4L
  }

  it should "fail under a one-byte limit, naming the limit, and release afterwards" in {
    val distinct = distinctOf
    val ex = intercept[MemoryLimitExceededException] {
      distinct.count(tiny)
    }
    shouldNameLimit(ex)
    distinct.count() shouldBe 4L
  }

  it should "count an empty input with no limit" in {
    DatasetPlans
      .ofIntPairs(Array.emptyIntArray, Array.emptyIntArray, 1)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .keys
      .distinct()
      .count() shouldBe 0L
  }

  private def distinctOf =
    DatasetPlans
      .ofIntPairs(
        Array(0, 1, 2, 3, 4, 5, 1, 3, 6, 9),
        Array(4, -2, 5, 1, 0, 8, 3, 7, -4, 2),
        2,
      )
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .keys
      .distinct()
