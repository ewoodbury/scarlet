package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 846: `ExtremumRows.of` checks its grouped map against
 * `QueryOptions.current.memoryLimitBytes` on the task thread. The query `MemoryAccount` is not
 * visible there, so the bound is enforced against the options here and is not shared with the
 * query account. A 1-byte limit refuses a non-empty working set for both min and max, a generous
 * limit and no limit keep today's rows, and an empty input estimates zero and succeeds under any
 * limit. Null keys drop, null values skip, a key whose values are all null emits no row, and key
 * order is first-seen.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class TestExtremumRowsMemoryLimit846 extends AnyFlatSpec with Matchers:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private val rows: Vector[(Any, Any)] = Vector(
    (1, 5),
    (2, 3),
    (1, 4),
    (2, 8),
    (3, 7),
    (null, 9),
    (4, null),
    (1, null),
  )

  private val minExpected: Seq[(Int, Int)] = Seq((1, 4), (2, 3), (3, 7))
  private val maxExpected: Seq[(Int, Int)] = Seq((1, 5), (2, 8), (3, 7))

  "min" should "fold with no limit and with a generous limit" in {
    ExtremumRows.of(rows, minimum = true) shouldBe minExpected
    QueryOptions.using(generous)(ExtremumRows.of(rows, minimum = true)) shouldBe minExpected
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val thrown = intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(ExtremumRows.of(rows, minimum = true))
    }
    thrown.limitBytes shouldBe 1L
  }

  "max" should "fold with no limit and with a generous limit" in {
    ExtremumRows.of(rows, minimum = false) shouldBe maxExpected
    QueryOptions.using(generous)(ExtremumRows.of(rows, minimum = false)) shouldBe maxExpected
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val thrown = intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(ExtremumRows.of(rows, minimum = false))
    }
    thrown.limitBytes shouldBe 1L
  }

  "an empty input" should "succeed under a 1-byte limit for min and max" in {
    QueryOptions.using(tiny)(
      ExtremumRows.of(Vector.empty[(Any, Any)], minimum = true),
    ) shouldBe Seq.empty[(Int, Int)]
    QueryOptions.using(tiny)(
      ExtremumRows.of(Vector.empty[(Any, Any)], minimum = false),
    ) shouldBe Seq.empty[(Int, Int)]
  }
