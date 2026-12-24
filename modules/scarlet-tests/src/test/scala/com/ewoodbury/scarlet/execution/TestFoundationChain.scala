package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.execution.schema.*

/**
 * Pins a value filter under the int-to-long widening.
 *
 * An int-pair scan, a value filter that keeps positive values, then `mapValues` to long, lowers to
 * `IntLongMapValue(FilterValue(Scan))`. The stored op class names the kernel, and
 * [[KindTable.known]] is [[Output.IntLongPairs]]. The widening asks [[PlanInfo.choose]] on the
 * filter child. The collect publishes a batch and matches the row collect. A value filter and a
 * whole-row filter above that chain lower, and so do the same filters above the map with no filter
 * under it. The shape comparison is the whole string.
 */
class TestFoundationChain extends FoundationPaths:

  "a value filter under the widening" should "choose IntLongMapValue and publish a batch" in {
    val mapped = filteredWidened
    PlanInfo.resetChooseCallsForTest()
    val root = PhysicalPlanner
      .lower(mapped.plan)
      .getOrElse(fail("PhysicalPlanner.lower returned None"))
    root.shape shouldBe "IntLongMapValue(FilterValue(Scan))"
    root match
      case _: PhysicalOp.IntLongMapValue => succeed
      case other => fail(s"expected IntLongMapValue, got $other")
    KindTable.known(root) match
      case _: Output.IntLongPairs => succeed
      case other => fail(s"expected Output.IntLongPairs, got $other")
    KindTable.known(root) should not be KindTable.AssumedIntLong
    PlanInfo.chooseCallsForTest should be > 0
    val rows = columnar {
      ColumnMetrics.withSink(new CountingSink) {
        val collected = mapped.collect().toSeq
        ColumnMetrics.batchCount should be > 0L
        collected
      }
    }
    rows shouldBe row(mapped.collect().toSeq)
  }

  "a filter above the widened map" should "lower above the map and above the filtered map" in {
    val byValue = widened.filterValues((value: Long) => value > 0L)
    val byRow = widened.filter((pair: (Int, Long)) => pair._2 > 0L)
    PhysicalPlanner.lower(byValue.plan).map(_.shape) shouldBe Some(
      "FilterValue(IntLongMapValue(Scan))",
    )
    PhysicalPlanner.lower(byRow.plan).map(_.shape) shouldBe Some(
      "FilterRow(IntLongMapValue(Scan))",
    )
    val pinnedByValue = filteredWidened.filterValues((value: Long) => value > 0L)
    val pinnedByRow = filteredWidened.filter((pair: (Int, Long)) => pair._2 > 0L)
    PhysicalPlanner.lower(pinnedByValue.plan).map(_.shape) shouldBe Some(
      "FilterValue(IntLongMapValue(FilterValue(Scan)))",
    )
    PhysicalPlanner.lower(pinnedByRow.plan).map(_.shape) shouldBe Some(
      "FilterRow(IntLongMapValue(FilterValue(Scan)))",
    )
  }

  /** Positive value filter, then the int value widened to long. */
  private def filteredWidened: Dataset[(Int, Long)] =
    intPairs
      .filterValues((value: Int) => value > 0)
      .mapValues[Int, Int, Long]((value: Int) => value.toLong)
