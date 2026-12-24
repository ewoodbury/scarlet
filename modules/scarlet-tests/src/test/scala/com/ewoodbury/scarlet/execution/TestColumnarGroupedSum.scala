package com.ewoodbury.scarlet.execution
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{ColumnPick, Plan, TypedKeyValue}
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/** Grouped-sum fusion and bounded take, outside the fixture lists. */
class TestColumnarGroupedSum
    extends AnyFlatSpec
    with ContractConfLifecycle
    with ColumnarContractFixture:

  "the columnar contract" should "keep fused grouped sum action-level and bounded take on its accepted physical shape" in {
    // A pair map that stays (Int, Int) lowers. tryGroupedSum still fuses that map. The peel label
    // names the walked steps, not the physical project.
    val mappedPairs =
      Plan.MapOp(pairSource, (pair: (Int, Int)) => (pair._1 + 1, pair._2 + pair._1))
    PhysicalPlanner.lower(mappedPairs).map(_.shape) shouldBe Some("Project(Scan)")
    TypedActs.tryRun(mappedPairs).map(_.flatMap(_.data).toList) shouldBe Some(
      rowResult(mappedPairs).toList,
    )
    TypedActs.tryTake(mappedPairs, 1) shouldBe Some(Seq(2 -> 11))
    TypedActs.tryGroupedSum(mappedPairs) shouldBe Some(66L)
    PhysicalPlanner.groupedSumPeel(mappedPairs) shouldBe Some("GroupedSum(MapPair(Scan))")

    // Erasure admits (Int, Int) => (Long, Int). The kernel declines, and tryGroupedSum does not
    // fuse it. The peel label is the walked MapPair step, not an action shape.
    val widenedPairs = Plan.MapOp(pairSource, (pair: (Int, Int)) => (pair._1.toLong, pair._2))
    PhysicalPlanner.lower(widenedPairs).map(_.shape) shouldBe Some("Project(Scan)")
    TypedActs.tryRun(widenedPairs).shouldBeEmpty
    TypedActs.tryGroupedSum(widenedPairs).shouldBeEmpty
    PhysicalPlanner.groupedSumPeel(widenedPairs) shouldBe Some("GroupedSum(MapPair(Scan))")
    DatasetPlans(widenedPairs).collect().toList shouldBe rowResult(widenedPairs).toList

    val longMapped = Plan.MapOp(longPairSource, (pair: (Long, Long)) => (pair._1, pair._2))
    PhysicalPlanner.lower(longMapped).map(_.shape) shouldBe Some("Project(Scan)")
    TypedActs.tryGroupedSum(longMapped).shouldBeEmpty
    TypedActs.tryRun(longMapped).map(_.flatMap(_.data).toList) shouldBe Some(
      rowResult(longMapped).toList,
    )
    val stringMapped =
      Plan.MapOp(stringKeySource, (pair: (String, Int)) => (pair._1, pair._2))
    PhysicalPlanner.lower(stringMapped).map(_.shape) shouldBe Some("Project(Scan)")
    TypedActs.tryGroupedSum(stringMapped).shouldBeEmpty
    TypedActs.tryRun(stringMapped).map(_.flatMap(_.data).toList) shouldBe Some(
      rowResult(stringMapped).toList,
    )

    TypedActs.tryGroupedSum(pairSource) shouldBe Some(60L)
    PhysicalPlanner.groupedSumPeel(pairSource) shouldBe Some("GroupedSum(Scan)")
    PhysicalPlanner.partitioning(emptyPairSource).map(_.layout) shouldBe Some(columnarLayout)
    PhysicalPlanner.lower(emptyPairSource).map(_.shape) shouldBe Some("Scan")
    PhysicalPlanner.groupedSumPeel(emptyPairSource) shouldBe Some("GroupedSum(Scan)")
    DatasetPlans(emptyPairSource).groupedSum shouldBe 0L
    DatasetPlans(emptyPairSource).collect() shouldBe empty
    DatasetPlans(emptyPairSource).take(3) shouldBe empty
    val keyFilter = TypedKeyValue.filterSlot(pairSource, ColumnPick.Key, (key: Int) => key > 1)
    TypedActs.tryGroupedSum(keyFilter) shouldBe Some(50L)
    PhysicalPlanner.groupedSumPeel(keyFilter) shouldBe Some("GroupedSum(FilterKey(Scan))")
    val valueFilter =
      TypedKeyValue.filterSlot(pairSource, ColumnPick.Value, (value: Int) => value > 10)
    TypedActs.tryGroupedSum(valueFilter) shouldBe Some(50L)
    PhysicalPlanner.groupedSumPeel(valueFilter) shouldBe Some("GroupedSum(FilterValue(Scan))")
    val rowFilter = Plan.FilterOp(pairSource, (pair: (Int, Int)) => pair._1 > 1)
    TypedActs.tryGroupedSum(rowFilter) shouldBe Some(50L)
    PhysicalPlanner.groupedSumPeel(rowFilter) shouldBe Some("GroupedSum(FilterRow(Scan))")

    val intPipeline = Plan.MapOp(
      Plan.FilterOp(intSource, (value: Int) => value % 2 == 0),
      (value: Int) => value * 10,
    )
    PhysicalPlanner.lower(intPipeline).map(_.shape) shouldBe Some("Pipeline2(Scan)")
    TypedActs.tryTake(intPipeline, 2) shouldBe Some(Seq(20, 40))

    val pairFilter =
      TypedKeyValue.filterSlot(pairSource, ColumnPick.Value, (value: Int) => value > 10)
    PhysicalPlanner.lower(pairFilter).map(_.shape) shouldBe Some("FilterValue(Scan)")
    TypedActs.tryTake(pairFilter, 1) shouldBe Some(Seq(2 -> 20))

    val stringPipeline = DatasetPlans(stringSource)
      .filterStringIn("red")
      .map(_.toUpperCase(java.util.Locale.ENGLISH))
      .plan
    PhysicalPlanner.lower(stringPipeline).map(_.shape) shouldBe Some("Pipeline1(Filter(Scan))")
    TypedActs.tryTake(stringPipeline, 1) shouldBe Some(Seq("RED"))
  }
