package com.ewoodbury.scarlet.execution
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/** Sort-merge, broadcast, and hash inner joins on the same pairs. */
class TestColumnarJoinStrategies
    extends AnyFlatSpec
    with ContractConfLifecycle
    with ColumnarContractFixture:

  "the columnar contract" should "run sort-merge on the columnar path and broadcast beside it" in {
    val left = DatasetPlans.fromIterable(Seq(1 -> 10, 1 -> 11, 2 -> 20), 2)
    val right = DatasetPlans.fromIterable(Seq(1 -> 100, 1 -> 101, 3 -> 30), 2)
    val sortMerge = left.sortMergeJoin(right).plan
    val broadcast = left.broadcastJoin(right).plan
    val plain = left.join(right).plan
    val hashed = left.shuffleHashJoin(right).plan
    val expected = Seq(
      1 -> ((10, 100)),
      1 -> ((10, 101)),
      1 -> ((11, 100)),
      1 -> ((11, 101)),
    )

    PhysicalPlanner.partitioning(sortMerge).map(_.layout) shouldBe Some(columnarLayout)
    PhysicalPlanner.lower(sortMerge).map(_.shape) shouldBe Some(
      "SortMergeJoin(Exchange(Scan), Exchange(Scan))",
    )
    TypedActs.tryRun(sortMerge) shouldBe defined
    TypedActs.tryTake(sortMerge, 1).shouldBeEmpty
    collected(sortMerge) should contain theSameElementsAs rowResult(sortMerge)
    rowResult(sortMerge) should contain theSameElementsAs expected

    PhysicalPlanner.partitioning(broadcast).map(_.layout) shouldBe Some(columnarLayout)
    PhysicalPlanner.lower(broadcast).map(_.shape) shouldBe Some("BroadcastJoin(Scan, Scan)")
    TypedActs.tryRun(broadcast) shouldBe defined
    collected(broadcast) should contain theSameElementsAs rowResult(broadcast)
    rowResult(broadcast) should contain theSameElementsAs expected

    PhysicalPlanner.partitioning(plain).map(_.layout) shouldBe Some(columnarLayout)
    PhysicalPlanner.lower(plain).map(_.shape) shouldBe Some("BroadcastJoin(Scan, Scan)")
    TypedActs.tryRun(plain) shouldBe defined
    collected(plain) should contain theSameElementsAs rowResult(plain)
    rowResult(plain) should contain theSameElementsAs expected

    PhysicalPlanner.partitioning(hashed).map(_.layout) shouldBe Some(columnarLayout)
    PhysicalPlanner.lower(hashed).map(_.shape) shouldBe Some(
      "HashJoin(Exchange(Scan), Exchange(Scan))",
    )
    TypedActs.tryRun(hashed) shouldBe defined
  }
