package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 759: typed distinct (`DistinctColumns`, reached through `Dedupe(Exchange(...))`)
 * reserves its working set against the query's memory account, so a `memoryLimitBytes` limit fails
 * with [[MemoryLimitExceededException]] instead of growing without bound. No limit, or a generous
 * one, keeps today's rows and order.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class TestTypedDistinctMemoryLimit759
    extends AnyFlatSpec
    with Matchers
    with SingleThreadColumnarLifecycle:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  "typed distinct under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      DatasetPlans.fromIterable(Seq(2, 1, 2, 1, 3, 3, 2), 2).distinct().collect(tiny)
    }
    intercept[MemoryLimitExceededException] {
      DatasetPlans.ofLongs(Array(2L, 1L, 2L, 1L, 3L, 3L, 2L), 2).distinct().collect(tiny)
    }
    intercept[MemoryLimitExceededException] {
      DatasetPlans.ofDoubles(Array(2.0, 1.0, 2.0, 1.0, 3.0, 3.0, 2.0), 2).distinct().collect(tiny)
    }
    intercept[MemoryLimitExceededException] {
      DatasetPlans
        .fromIterable(Seq(2.0f, 1.0f, 2.0f, 1.0f, 3.0f, 3.0f, 2.0f), 2)
        .distinct()
        .collect(tiny)
    }
    intercept[MemoryLimitExceededException] {
      DatasetPlans.fromIterable(Seq("b", "a", "b", "a", "c", "c", "b"), 2).distinct().collect(tiny)
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    DatasetPlans.fromIterable(Seq(2, 1, 2, 1, 3, 3, 2), 2).distinct().collect() shouldBe Vector(
      1,
      2,
      3,
    )
    DatasetPlans
      .fromIterable(Seq(2, 1, 2, 1, 3, 3, 2), 2)
      .distinct()
      .collect(generous) shouldBe Vector(1, 2, 3)
    DatasetPlans
      .ofLongs(Array(2L, 1L, 2L, 1L, 3L, 3L, 2L), 2)
      .distinct()
      .collect() shouldBe Vector(1L, 2L, 3L)
    DatasetPlans
      .ofLongs(Array(2L, 1L, 2L, 1L, 3L, 3L, 2L), 2)
      .distinct()
      .collect(generous) shouldBe Vector(1L, 2L, 3L)
    DatasetPlans
      .ofDoubles(Array(2.0, 1.0, 2.0, 1.0, 3.0, 3.0, 2.0), 2)
      .distinct()
      .collect() shouldBe Vector(2.0, 1.0, 3.0)
    DatasetPlans
      .ofDoubles(Array(2.0, 1.0, 2.0, 1.0, 3.0, 3.0, 2.0), 2)
      .distinct()
      .collect(generous) shouldBe Vector(2.0, 1.0, 3.0)
    DatasetPlans
      .fromIterable(Seq(2.0f, 1.0f, 2.0f, 1.0f, 3.0f, 3.0f, 2.0f), 2)
      .distinct()
      .collect() shouldBe Vector(2.0f, 1.0f, 3.0f)
    DatasetPlans
      .fromIterable(Seq(2.0f, 1.0f, 2.0f, 1.0f, 3.0f, 3.0f, 2.0f), 2)
      .distinct()
      .collect(generous) shouldBe Vector(2.0f, 1.0f, 3.0f)
    DatasetPlans
      .fromIterable(Seq("b", "a", "b", "a", "c", "c", "b"), 2)
      .distinct()
      .collect() shouldBe Vector("a", "b", "c")
    DatasetPlans
      .fromIterable(Seq("b", "a", "b", "a", "c", "c", "b"), 2)
      .distinct()
      .collect(generous) shouldBe Vector("a", "b", "c")
  }

  it should "keep one null beside zero, and return empty for empty input" in {
    val absent: java.lang.Long = null
    val rows = Seq[java.lang.Long](
      java.lang.Long.valueOf(1L),
      absent,
      java.lang.Long.valueOf(0L),
      java.lang.Long.valueOf(1L),
      absent,
    )
    val distinct = DatasetPlans.fromIterable(rows, 2).distinct()
    val kept = distinct.collect().iterator.toList
    kept.count(_ == null) shouldBe 1
    kept.collect { case value: java.lang.Long => value.longValue() }.sorted shouldBe Vector(0L, 1L)
    distinct.collect(generous).iterator.toList shouldBe kept
    DatasetPlans.fromIterable(Seq.empty[Int], 3).distinct().collect() shouldBe empty
  }

  it should "work with one partition and with all-duplicate input" in {
    DatasetPlans.fromIterable(Seq(5, 5, 5, 5), 1).distinct().collect() shouldBe Vector(5)
    DatasetPlans.fromIterable(Seq(5, 5, 5, 5), 1).distinct().collect(generous) shouldBe Vector(5)
  }

  "the reservation" should "be released after a failure" in {
    intercept[MemoryLimitExceededException] {
      DatasetPlans.fromIterable(Seq(2, 1, 2, 1, 3, 3, 2), 2).distinct().collect(tiny)
    }
    DatasetPlans.fromIterable(Seq(2, 1, 2, 1, 3, 3, 2), 2).distinct().collect() shouldBe Vector(
      1,
      2,
      3,
    )
  }
