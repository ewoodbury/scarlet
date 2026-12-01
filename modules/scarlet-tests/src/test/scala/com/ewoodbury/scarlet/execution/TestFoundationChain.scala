package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.execution.schema.*

/**
 * Pins a value filter under the int-to-long widening.
 *
 * An int-pair scan, a value filter that keeps positive values, then `mapValues` to long, lowers to
 * `IntLongMapValue(FilterValue(Scan))`. [[Describe.choice]] is [[KernelChoice.IntLongMapValue]]
 * and [[Layout.known]] is [[Output.IntLongPairs]]. The widening asks [[ColumnBinding.choose]] on
 * the filter child. The collect publishes a batch and matches the row collect. A value filter and
 * a whole-row filter above that chain lower, and so do the same filters above the map with no
 * filter under it. The shape comparison is the whole string.
 */
class TestFoundationChain extends FoundationPaths:

  "a value filter under the widening" should "choose IntLongMapValue and publish a batch" in {
    val mapped = filteredWidened
    ColumnBinding.resetChooseCallsForTest()
    val root = ColumnarPlanner
      .lower(mapped.plan)
      .getOrElse(fail("ColumnarPlanner.lower returned None"))
    root.shape shouldBe "IntLongMapValue(FilterValue(Scan))"
    root match
      case _: PhysicalOp.IntLongMapValue => succeed
      case other => fail(s"expected IntLongMapValue, got $other")
    describe(mapped.plan).choice shouldBe KernelChoice.IntLongMapValue
    Layout.known(root) match
      case _: Output.IntLongPairs => succeed
      case other => fail(s"expected Output.IntLongPairs, got $other")
    Layout.known(root) should not be Layout.AssumedIntLong
    ColumnBinding.chooseCallsForTest should be > 0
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
    ColumnarPlanner.lower(byValue.plan).map(_.shape) shouldBe Some(
      "FilterValue(IntLongMapValue(Scan))",
    )
    ColumnarPlanner.lower(byRow.plan).map(_.shape) shouldBe Some(
      "FilterRow(IntLongMapValue(Scan))",
    )
    val pinnedByValue = filteredWidened.filterValues((value: Long) => value > 0L)
    val pinnedByRow = filteredWidened.filter((pair: (Int, Long)) => pair._2 > 0L)
    ColumnarPlanner.lower(pinnedByValue.plan).map(_.shape) shouldBe Some(
      "FilterValue(IntLongMapValue(FilterValue(Scan)))",
    )
    ColumnarPlanner.lower(pinnedByRow.plan).map(_.shape) shouldBe Some(
      "FilterRow(IntLongMapValue(FilterValue(Scan)))",
    )
  }

  /** Positive value filter, then the int value widened to long. */
  private def filteredWidened: DistCollection[(Int, Long)] =
    intPairs
      .filterValues((value: Int) => value > 0)
      .mapValues[Int, Int, Long]((value: Int) => value.toLong)
