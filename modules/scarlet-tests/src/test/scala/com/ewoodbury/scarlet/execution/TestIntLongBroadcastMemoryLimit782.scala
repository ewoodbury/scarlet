package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{Plan, TypedJoin}
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 782: `IntLongJoinColumns.broadcast` reserves the right-side build estimate against
 * the active query's memory account, the same way `shuffled` does. With no limit the results are
 * unchanged; a 1-byte limit fails with [[MemoryLimitExceededException]] and never spills.
 */
class TestIntLongBroadcastMemoryLimit782 extends IntLongJoinSupport:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private val left = widened(Array(1, 2, 2), Array(10, 20, 30))
  private val right = widened(Array(2, 4), Array(5, 6))

  private def inner(left: Dataset[(Int, Long)], right: Dataset[(Int, Long)]): Plan[?] =
    left.broadcastJoin(right).plan

  private def leftOuter(left: Dataset[(Int, Long)], right: Dataset[(Int, Long)]): Plan[?] =
    TypedJoin.leftOuter(left.plan, right.plan, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)))

  private def rightOuter(left: Dataset[(Int, Long)], right: Dataset[(Int, Long)]): Plan[?] =
    TypedJoin.rightOuter(left.plan, right.plan, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)))

  private def fullOuter(left: Dataset[(Int, Long)], right: Dataset[(Int, Long)]): Plan[?] =
    TypedJoin.fullOuter(left.plan, right.plan, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast)))

  private def run(plan: Plan[?], options: QueryOptions): Seq[?] =
    DatasetPlans(plan).collect(options).toList

  private def refused(plan: Plan[?]): Unit =
    val thrown = intercept[MemoryLimitExceededException] {
      val _ = run(plan, tiny)
    }
    thrown.limitBytes shouldBe 1L

  "broadcast int-long joins" should "take the broadcast path for all four places" in {
    shape(inner(left, right)) shouldBe
      "IntLongBroadcastJoin(IntLongMapValue(Scan), IntLongMapValue(Scan))"
    shape(leftOuter(left, right)) shouldBe
      "IntLongBroadcastLeftOuter(IntLongMapValue(Scan), IntLongMapValue(Scan))"
    shape(rightOuter(left, right)) shouldBe
      "IntLongBroadcastRightOuter(IntLongMapValue(Scan), IntLongMapValue(Scan))"
    shape(fullOuter(left, right)) shouldBe
      "IntLongBroadcastFullOuter(IntLongMapValue(Scan), IntLongMapValue(Scan))"
  }

  it should "match the row join with no limit" in {
    seen(run(inner(left, right), QueryOptions())) shouldBe Seq(
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
    )
    seen(run(leftOuter(left, right), QueryOptions())) shouldBe Seq(
      (Some(1), LongCell.Value(10L), LongCell.Missing),
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
    )
    seen(run(rightOuter(left, right), QueryOptions())) shouldBe Seq(
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
      (Some(4), LongCell.Missing, LongCell.Value(6L)),
    )
    seen(run(fullOuter(left, right), QueryOptions())) shouldBe Seq(
      (Some(1), LongCell.Value(10L), LongCell.Missing),
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
      (Some(4), LongCell.Missing, LongCell.Value(6L)),
    )
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    refused(inner(left, right))
    refused(leftOuter(left, right))
    refused(rightOuter(left, right))
    refused(fullOuter(left, right))
  }

  it should "succeed under a generous limit" in {
    seen(run(inner(left, right), generous)) shouldBe Seq(
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
    )
    seen(run(leftOuter(left, right), generous)) shouldBe Seq(
      (Some(1), LongCell.Value(10L), LongCell.Missing),
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
    )
    seen(run(rightOuter(left, right), generous)) shouldBe Seq(
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
      (Some(4), LongCell.Missing, LongCell.Value(6L)),
    )
    seen(run(fullOuter(left, right), generous)) shouldBe Seq(
      (Some(1), LongCell.Value(10L), LongCell.Missing),
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
      (Some(4), LongCell.Missing, LongCell.Value(6L)),
    )
  }

  it should "release the reservation after success and after failure" in {
    // A refused reservation must not leak into the next query: the same joins run cleanly
    // afterwards, and a generous-limit run can be repeated.
    refused(inner(left, right))
    refused(fullOuter(left, right))
    seen(run(inner(left, right), generous)) shouldBe Seq(
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
    )
    seen(run(fullOuter(left, right), generous)) shouldBe Seq(
      (Some(1), LongCell.Value(10L), LongCell.Missing),
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
      (Some(4), LongCell.Missing, LongCell.Value(6L)),
    )
    seen(run(fullOuter(left, right), generous)) shouldBe Seq(
      (Some(1), LongCell.Value(10L), LongCell.Missing),
      (Some(2), LongCell.Value(20L), LongCell.Value(5L)),
      (Some(2), LongCell.Value(30L), LongCell.Value(5L)),
      (Some(4), LongCell.Missing, LongCell.Value(6L)),
    )
  }

  it should "join against an empty build side with no limit" in {
    val emptyRight = widened(Array.emptyIntArray, Array.emptyIntArray)
    seen(run(inner(left, emptyRight), QueryOptions())) shouldBe
      Seq.empty[(Option[Int], LongCell, LongCell)]
    seen(run(leftOuter(left, emptyRight), QueryOptions())) shouldBe Seq(
      (Some(1), LongCell.Value(10L), LongCell.Missing),
      (Some(2), LongCell.Value(20L), LongCell.Missing),
      (Some(2), LongCell.Value(30L), LongCell.Missing),
    )
    seen(run(rightOuter(left, emptyRight), QueryOptions())) shouldBe
      Seq.empty[(Option[Int], LongCell, LongCell)]
    seen(run(fullOuter(left, emptyRight), QueryOptions())) shouldBe Seq(
      (Some(1), LongCell.Value(10L), LongCell.Missing),
      (Some(2), LongCell.Value(20L), LongCell.Missing),
      (Some(2), LongCell.Value(30L), LongCell.Missing),
    )
  }
