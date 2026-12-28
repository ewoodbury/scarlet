package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 834: `IntLongGroup.columns` estimates `WideGroupSpill.retainedBytes(rows, 2) +
 * 8 * ColumnHash.tableSize(rows)` and reserves it against the active query's memory account
 * before `IntLongMap.widen` and the int key table are built, so a `memoryLimitBytes` limit fails
 * with [[MemoryLimitExceededException]] instead of growing without bound. `IntLongReduce` does
 * the same through its own `reserved` form. A 1-byte limit refuses the group, a generous limit
 * and no limit keep the same groups, and empty input estimates zero and succeeds under any limit.
 */
class TestIntLongGroupMemoryLimit834
    extends AnyFlatSpec
    with Matchers
    with SingleThreadColumnarLifecycle:

  private val widen: Int => Long = value => value.toLong

  private def grouped(rows: Array[(Int, Int)]) =
    ofIntPairs(rows.map(_._1), rows.map(_._2), 2).mapValues(widen).groupByKey

  private val rows = Array((1, 10), (1, 20), (2, 30), (2, 40), (3, 50))

  "an int-long group under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        grouped(rows).collect()
      }
    }
  }

  it should "keep its groups with no limit and with a generous limit" in {
    def shape(collect: => Iterable[(Int, Iterable[Long])]): List[(Int, List[Long])] =
      collect.map { case (key, values) => (key, values.toList.sorted) }.toList.sortBy(_._1)
    val expected = shape(grouped(rows).collect())
    QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L << 40))) {
      shape(grouped(rows).collect()) shouldBe expected
    }
    expected shouldBe List((1, List(10L, 20L)), (2, List(30L, 40L)), (3, List(50L)))
  }

  "an empty int-long group under a tiny memory limit" should "succeed, estimating zero" in {
    QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      grouped(Array.empty[(Int, Int)]).collect() shouldBe empty
    }
  }
