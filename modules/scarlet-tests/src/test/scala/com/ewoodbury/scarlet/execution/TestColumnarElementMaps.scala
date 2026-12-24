package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.Plan

/**
 * Type-changing element maps stay on the row path; a boolean project after a filter is refused.
 */
class TestColumnarElementMaps
    extends AnyFlatSpec
    with ContractConfLifecycle
    with ColumnarContractFixture:

  "the columnar contract" should "refuse a boolean project after a filter and run the mapper once per survivor" in {
    booleanFilterThenMap.observe()
  }

  it should "keep a type-changing element map on the row path" in {
    val intToLong = Plan.MapOp(intSource, (value: Int) => value.toLong)
    val intToPair = Plan.MapOp(intSource, (value: Int) => (value, value))
    val filteredToString = Plan.MapOp(
      Plan.FilterOp(intSource, (value: Int) => value > 0),
      (value: Int) => value.toString,
    )
    val doubleToInt = Plan.MapOp(doubleSource, (value: Double) => value.toInt)
    val stringLength = Plan.MapOp(stringSource, (value: String) => value.length)
    val insidePipeline = Plan.FilterOp(
      Plan.MapOp(
        Plan.MapOp(intSource, (value: Int) => value + 1),
        (value: Int) => value.toString,
      ),
      (value: String) => value.nonEmpty,
    )
    val preserved = Plan.MapOp(intSource, (value: Int) => value + 1)
    val preservedDouble = Plan.MapOp(doubleSource, (value: Double) => value + 1.0)

    assertRowPath(intToLong)
    assertRowPath(intToPair)
    assertRowPath(filteredToString)
    assertRowPath(doubleToInt)
    assertRowPath(stringLength)
    assertRowPath(insidePipeline)
    DatasetPlans(intToLong).collect() shouldBe Seq(1L, 2L, 3L, 4L)
    DatasetPlans(intToPair).collect() shouldBe Seq((1, 1), (2, 2), (3, 3), (4, 4))
    DatasetPlans(filteredToString).collect() shouldBe Seq("1", "2", "3", "4")
    DatasetPlans(doubleToInt).collect() shouldBe Seq(1, 2, 3)
    DatasetPlans(stringLength).collect() shouldBe Seq(3, 4, 5)
    DatasetPlans(insidePipeline).collect() shouldBe Seq("2", "3", "4", "5")

    PhysicalPlanner.partitioning(preserved) shouldBe Some(narrowInfo(2, columnarLayout))
    DatasetPlans(preserved).collect() shouldBe Seq(2, 3, 4, 5)
    PhysicalPlanner.partitioning(preservedDouble) shouldBe Some(narrowInfo(2, columnarLayout))
    DatasetPlans(preservedDouble).collect() shouldBe Seq(2.5, 3.5, 4.5)
  }
