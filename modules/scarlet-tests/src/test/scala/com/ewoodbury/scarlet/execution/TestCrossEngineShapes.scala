package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.PlanInfo.ReducerWitness
import com.ewoodbury.scarlet.execution.schema.KernelChoice
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Known answers for the added cross-engine shapes, on one small int table.
 *
 * The filter is `k % 3 != 0` and `v >= 0`, except the top-N shape, which filters `sk`, and
 * `filter-joinagg`, which also keeps right values below 50 and then sums by the join key. The
 * generic value sort still declines; `sortByIntValueDesc` lowers.
 */
class TestCrossEngineShapes extends AnyFlatSpec with Matchers with ColumnarExecLifecycle:

  override protected def testSpillEnabled: Boolean = true

  private val add: (Int, Int) => Int = _ + _

  private def joinSides: (Dataset[(Int, Int)], Dataset[(Int, Int)]) =
    (
      DatasetPlans.ofIntPairs(Array(1, 2, 3, 4, 5), Array(10, 20, 5, -1, 7), partitions),
      DatasetPlans.ofIntPairs(Array(1, 1, 2, 3, 4, 5), Array(10, 20, 10, 5, 0, 60), partitions),
    )

  private val partitions = 2

  // Kept rows are (2, 5), (4, 0), (5, 8), (1, 3). Keys divisible by 3 drop.
  private val groupKeys = Array(0, 1, 2, 3, 4, 5, 1, 3, 6, 9)
  private val groupValues = Array(4, -2, 5, 1, 0, 8, 3, 7, -4, 2)

  // Each source partition has four rows. The largest values are the last two of partition 1.
  private val topKeys = Array(4, 7, 8, 3, 5, 6, 1, 2)
  private val topValues = Array(10, 1, -1, 8, 9, 7, 100, 99)

  "filter-distinct" should "count the surviving keys" in {
    val data = filtered(groupKeys, groupValues)
    val distinct = CrossEngineShapes.distinct(data)
    PhysicalPlanner.lower(distinct.plan).map(_.shape) shouldBe Some(
      "Dedupe(Exchange(Key(FilterValue(FilterKey(Scan)))))",
    )
    distinct.count() shouldBe 4L
    TypedActs.tryCount(distinct.plan) shouldBe Some(4L)
    DistinctKernel.resetIntsForTest()
    distinct.count() shouldBe 4L
    TypedActs.tryCount(distinct.plan) shouldBe Some(4L)
    DistinctKernel.intsCallsForTest shouldBe 0
    distinct.collect().toSeq.sorted shouldBe Seq(1, 2, 4, 5)
    DistinctKernel.intsCallsForTest should be > 0
    data.countByKey.collect().toMap shouldBe Map(1 -> 1, 2 -> 1, 4 -> 1, 5 -> 1)
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      DistinctKernel.resetIntsForTest()
      distinct.count() shouldBe 4L
      TypedActs.tryCount(distinct.plan) shouldBe Some(4L)
      DistinctKernel.intsCallsForTest shouldBe 0
    finally EngineConfig.set(saved)
  }

  it should "count one null key and keep zero distinct from it" in {
    // Partition split puts one null in each half. Value filter keeps both. Key filter drops them.
    val rows = Seq(
      erased(Some(0), Some(5)),
      erased(None, Some(8)),
      erased(Some(2), Some(3)),
      erased(Some(1), Some(-3)),
      erased(None, Some(2)),
      erased(Some(4), Some(9)),
      erased(Some(2), Some(7)),
    )
    val data = DatasetPlans.fromIterable(rows, partitions)
    val byValue = data.filterValues((value: Int) => value >= 0).keys.distinct()
    PhysicalPlanner.lower(byValue.plan).map(_.shape) shouldBe Some(
      "Dedupe(Exchange(Key(FilterValue(Scan))))",
    )
    byValue.count() shouldBe 4L
    TypedActs.tryCount(byValue.plan) shouldBe Some(4L)
    DistinctKernel.resetIntsForTest()
    TypedActs.tryCount(byValue.plan) shouldBe Some(4L)
    DistinctKernel.intsCallsForTest shouldBe 0
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      byValue.count() shouldBe 4L
      TypedActs.tryCount(byValue.plan) shouldBe Some(4L)
    finally EngineConfig.set(saved)
    val both = data
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .keys
      .distinct()
    PhysicalPlanner.lower(both.plan).map(_.shape) shouldBe Some(
      "Dedupe(Exchange(Key(FilterValue(FilterKey(Scan)))))",
    )
    both.count() shouldBe 2L
    TypedActs.tryCount(both.plan) shouldBe Some(2L)
    EngineConfig.set(saved.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      both.count() shouldBe 2L
    finally EngineConfig.set(saved)
  }

  "filter-twogroup" should "return the count and the sum of each surviving key" in {
    val data = filtered(groupKeys, groupValues)
    val grouped = CrossEngineShapes.twoGroup(data)
    // The kindless count-sum group replaces the typed CountSum node for int pairs.
    PhysicalPlanner.lower(grouped.plan).map(_.shape) shouldBe Some(
      "WideGroup(FilterValue(FilterKey(Scan)))",
    )
    val rows = grouped.collect()
    rows.map { case (key, count, sum) => key -> (count, sum) }.toMap shouldBe Map(
      1 -> (1, 3L),
      2 -> (1, 5L),
      4 -> (1, 0L),
      5 -> (1, 8L),
    )
    CrossEngineShapes.tripleChecksum(rows) shouldBe 11672L
  }

  "filter-keymod" should "count rows by key modulo 100" in {
    val data = filtered(groupKeys, groupValues)
    val counted = CrossEngineShapes.keyMod(data)
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "WideGroup(MapKey(FilterValue(FilterKey(Scan))))",
    )
    counted.collect().toMap shouldBe Map(1 -> 1, 2 -> 1, 4 -> 1, 5 -> 1)
    CrossEngineShapes.pairChecksum(counted.collect()) shouldBe 376L
  }

  "filter-topn" should "keep the first rows in value order" in {
    val data = filtered(topKeys, topValues)
    val sorted = CrossEngineShapes.sorted(data)
    PhysicalPlanner.lower(sorted.plan).map(_.shape) shouldBe Some(
      "SortByIntValueDesc(FilterValue(FilterKey(Scan)))",
    )
    // The winning rows sit past index 2 in their source partition. A limit applied before
    // the sort would drop them.
    val winners = List(1 -> 100, 2 -> 99, 4 -> 10)
    sorted.collect().take(3) shouldBe winners
    CrossEngineShapes.pairChecksum(sorted.collect().take(3)) shouldBe 426L
    val sink = new CountingSink
    val taken = ColumnMetrics.withSink(sink)(sorted.take(3))
    taken shouldBe winners
    CrossEngineShapes.pairChecksum(taken) shouldBe 426L
    sink.primitiveEncodeCount shouldBe 0L
    sink.fusedCount should be > 0L
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      sorted.take(3) shouldBe winners
    finally EngineConfig.set(saved)
  }

  "filter-joinagg" should "sum the left value once per filtered match" in {
    // Left keeps (1, 10), (2, 20), (5, 7). Right keeps (1, 10), (1, 20), (2, 10), (4, 0).
    // Key 1 matches twice, so its left value is added twice.
    val (left, right) = joinSides
    val aggregated = CrossEngineShapes.joinAgg(left, right, filters = 2)
    val joined = left
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .join(
        right
          .filterKeys((key: Int) => key % 3 != 0)
          .filterValues((value: Int) => value < 50),
      )

    PhysicalPlanner.lower(aggregated.plan).map(_.shape) shouldBe Some(
      "WideCompute(WideHashJoin(WideGroupList(Scan),WideGroupList(WideProject(Scan))))",
    )
    PhysicalPlanner.partitioning(aggregated.plan).isDefined shouldBe true
    TypedActs.tryRun(aggregated.plan).isDefined shouldBe true
    PhysicalPlanner.lower(joined.plan).map(_.shape) shouldBe Some(
      "HashJoin(Exchange(FilterValue(FilterKey(Scan))), Exchange(FilterValue(FilterKey(Scan))))",
    )
    JoinWriteRuns.resetRunsForTest()
    joined.collect().iterator.hasNext shouldBe true
    JoinWriteRuns.runsForTest should be > 0L
    val projected = joined.map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
    val projectedOp = PhysicalPlanner.lower(projected.plan).get
    projectedOp.shape shouldBe (
      "Project(" +
        "HashJoin(Exchange(FilterValue(FilterKey(Scan))), Exchange(FilterValue(FilterKey(Scan))))" +
        ")"
    )
    projectedOp.kind shouldBe PhysicalOp.Kind.Triples
    projectedOp.schema shouldBe Vector(LogicalType.Int32, LogicalType.Int64)
    TypedActs.tryRun(projected.plan).isEmpty shouldBe true
    val generic = projected.reduceByKey((left: Long, right: Long) => left + right)
    val genericOp = PhysicalPlanner.lower(generic.plan).get
    genericOp.shape should startWith("HashAggregate(Exchange(Project(")
    genericOp.shape should not include "SortMergeJoin"
    genericOp.schema shouldBe Vector(LogicalType.Int32, LogicalType.Int64)
    TypedActs.tryRun(generic.plan).isDefined shouldBe true
    JoinWriteRuns.resetRunsForTest()
    val summed = generic.collect().toMap
    JoinWriteRuns.runsForTest shouldBe 0L
    summed shouldBe Map(1 -> 20L, 2 -> 20L)
    CrossEngineShapes.sumChecksum(summed) shouldBe 133L
    EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      JoinWriteRuns.resetRunsForTest()
      generic.collect().toMap shouldBe summed
      JoinWriteRuns.runsForTest shouldBe 0L
    finally EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = 8192))
    val counted = projected.countByKey
    val countedOp = PhysicalPlanner.lower(counted.plan).get
    countedOp.shape should include("CountByKey(Exchange(Project(HashJoin")
    countedOp.shape should not include "SortMergeJoin"
    TypedActs.tryRun(counted.plan).isDefined shouldBe true
    JoinWriteRuns.resetRunsForTest()
    HashCount.resetByKeyForTest()
    val counts = counted.collect().toMap
    JoinWriteRuns.runsForTest shouldBe 0L
    HashCount.byKeyCallsForTest shouldBe 0
    counts shouldBe Map(1 -> 2, 2 -> 1)
    CrossEngineShapes.pairChecksum(counts) shouldBe 96L
    EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      JoinWriteRuns.resetRunsForTest()
      HashCount.resetByKeyForTest()
      counted.collect().toMap shouldBe counts
      JoinWriteRuns.runsForTest shouldBe 0L
      HashCount.byKeyCallsForTest shouldBe 0
    finally EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = 8192))
    val kept = EngineConfig.get
    EngineConfig.set(kept.copy(columnarExecution = false))
    val rowCounts = counted.collect().toMap
    EngineConfig.set(kept)
    counts shouldBe rowCounts
    val countedChanged = joined.map { case (key, (leftValue, _)) =>
      (leftValue, key.toLong)
    }.countByKey
    PhysicalPlanner.lower(countedChanged.plan).map(_.shape).get should include(
      "CountByKey(Exchange(Project(",
    )
    JoinWriteRuns.resetRunsForTest()
    HashCount.resetByKeyForTest()
    countedChanged.collect().toMap shouldBe Map(10 -> 2, 20 -> 1)
    JoinWriteRuns.runsForTest shouldBe 0L
    HashCount.byKeyCallsForTest shouldBe 0
    val changed = joined
      .map { case (key, (leftValue, _)) => (leftValue, key.toLong) }
      .reduceByKey((left: Long, right: Long) => left + right)
    val changedShape = PhysicalPlanner.lower(changed.plan).map(_.shape).get
    changedShape should include("HashAggregate(Exchange(Project(")
    JoinWriteRuns.resetRunsForTest()
    changed.collect().toMap shouldBe Map(10 -> 2L, 20 -> 2L)
    JoinWriteRuns.runsForTest shouldBe 0L
    val nested = joined
      .map { case (key, pair) => (key, pair) }
      .reduceByKey((left: (Int, Int), right: (Int, Int)) =>
        (left._1 + right._1, left._2 + right._2),
      )
    PhysicalPlanner.lower(nested.plan).shouldBeEmpty
    TypedActs.tryRun(nested.plan).isEmpty shouldBe true
    val nestedCount = joined.map { case (key, pair) => (key, pair) }.countByKey
    PhysicalPlanner.lower(nestedCount.plan).isDefined shouldBe true
    TypedActs.tryRun(nestedCount.plan).isEmpty shouldBe true
    val countDeclined = intercept[ColumnarFallback] {
      RunColumns.interpret(PhysicalPlanner.lower(nestedCount.plan).get)
    }
    countDeclined.getMessage should include("(Int, Long)")
    val columnarOn = EngineConfig.get
    EngineConfig.set(columnarOn.copy(columnarExecution = false))
    val rowPairs = nested.collect().toMap
    EngineConfig.set(columnarOn)
    nested.collect().toMap shouldBe rowPairs
    rowPairs shouldBe Map(1 -> (20, 30), 2 -> (20, 10))
    aggregated.collect().toMap shouldBe Map(1 -> 20L, 2 -> 20L)
    CrossEngineShapes.sumChecksum(aggregated.collect()) shouldBe 133L
  }

  "a hinted triple project" should "reduce by hashing both sides" in {
    val (left, right) = joinSides
    val filteredLeft = left
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
    val filteredRight = right
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value < 50)
    val sortJoined = filteredLeft.sortMergeJoin(filteredRight)
    PhysicalPlanner.lower(sortJoined.plan).map(_.shape).get should include("SortMergeJoin")
    val sortSum = sortJoined
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .reduceByKey((left: Long, right: Long) => left + right)
    val sortOp = PhysicalPlanner.lower(sortSum.plan).get
    sortOp.shape should startWith("HashAggregate(Exchange(Project(")
    sortOp.shape should include("HashJoin")
    sortOp.shape should not include "SortMergeJoin"
    TypedActs.tryRun(sortSum.plan).isDefined shouldBe true
    Task.resetSortMergeJoinRunsForTest()
    JoinWriteRuns.resetRunsForTest()
    val summed = sortSum.collect().toMap
    Task.sortMergeJoinRunsForTest shouldBe 0
    JoinWriteRuns.runsForTest shouldBe 0L
    summed shouldBe Map(1 -> 20L, 2 -> 20L)
    CrossEngineShapes.sumChecksum(summed) shouldBe 133L
    val savedBatch = EngineConfig.get
    EngineConfig.set(savedBatch.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      JoinWriteRuns.resetRunsForTest()
      sortSum.collect().toMap shouldBe summed
      JoinWriteRuns.runsForTest shouldBe 0L
    finally EngineConfig.set(savedBatch)
    val savedRow = EngineConfig.get
    EngineConfig.set(savedRow.copy(columnarExecution = false))
    val rowSum = sortSum.collect().toMap
    EngineConfig.set(savedRow)
    summed shouldBe rowSum
    val sortCount = sortJoined.map { case (key, (leftValue, _)) =>
      (key, leftValue.toLong)
    }.countByKey
    val sortCountOp = PhysicalPlanner.lower(sortCount.plan).get
    sortCountOp.shape should include("CountByKey(Exchange(Project(HashJoin")
    sortCountOp.shape should not include "SortMergeJoin"
    TypedActs.tryRun(sortCount.plan).isDefined shouldBe true
    Task.resetSortMergeJoinRunsForTest()
    JoinWriteRuns.resetRunsForTest()
    HashCount.resetByKeyForTest()
    val counts = sortCount.collect().toMap
    Task.sortMergeJoinRunsForTest shouldBe 0
    JoinWriteRuns.runsForTest shouldBe 0L
    HashCount.byKeyCallsForTest shouldBe 0
    counts shouldBe Map(1 -> 2, 2 -> 1)
    CrossEngineShapes.pairChecksum(counts) shouldBe 96L
    EngineConfig.set(savedBatch.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      JoinWriteRuns.resetRunsForTest()
      HashCount.resetByKeyForTest()
      sortCount.collect().toMap shouldBe counts
      JoinWriteRuns.runsForTest shouldBe 0L
      HashCount.byKeyCallsForTest shouldBe 0
    finally EngineConfig.set(savedBatch)
    val changed = sortJoined
      .map { case (key, (leftValue, _)) => (leftValue, key.toLong) }
      .reduceByKey((left: Long, right: Long) => left + right)
    PhysicalPlanner.lower(changed.plan).map(_.shape).get should include(
      "HashAggregate(Exchange(Project(",
    )
    JoinWriteRuns.resetRunsForTest()
    changed.collect().toMap shouldBe Map(10 -> 2L, 20 -> 2L)
    JoinWriteRuns.runsForTest shouldBe 0L
    val broadcastJoined = filteredLeft.broadcastJoin(filteredRight)
    PhysicalPlanner.lower(broadcastJoined.plan).map(_.shape).get should include("BroadcastJoin")
    val broadcastSum = broadcastJoined
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .reduceByKey((left: Long, right: Long) => left + right)
    val broadcastShape = PhysicalPlanner.lower(broadcastSum.plan).map(_.shape).get
    broadcastShape should startWith("HashAggregate(Exchange(Project(")
    broadcastShape should not include "BroadcastJoin"
    JoinWriteRuns.resetRunsForTest()
    broadcastSum.collect().toMap shouldBe summed
    JoinWriteRuns.runsForTest shouldBe 0L
    val broadcastCount = broadcastJoined.map { case (key, (leftValue, _)) =>
      (key, leftValue.toLong)
    }.countByKey
    val broadcastCountShape = PhysicalPlanner.lower(broadcastCount.plan).map(_.shape).get
    broadcastCountShape should include("CountByKey(Exchange(Project(HashJoin")
    broadcastCountShape should not include "BroadcastJoin"
    broadcastCountShape should not include "SortMergeJoin"
    TypedActs.tryRun(broadcastCount.plan).isDefined shouldBe true
    JoinWriteRuns.resetRunsForTest()
    HashCount.resetByKeyForTest()
    val broadcastCounts = broadcastCount.collect().toMap
    JoinWriteRuns.runsForTest shouldBe 0L
    HashCount.byKeyCallsForTest shouldBe 0
    broadcastCounts shouldBe Map(1 -> 2, 2 -> 1)
    CrossEngineShapes.pairChecksum(broadcastCounts) shouldBe 96L
    EngineConfig.set(savedBatch.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      JoinWriteRuns.resetRunsForTest()
      HashCount.resetByKeyForTest()
      broadcastCount.collect().toMap shouldBe broadcastCounts
      JoinWriteRuns.runsForTest shouldBe 0L
      HashCount.byKeyCallsForTest shouldBe 0
    finally EngineConfig.set(savedBatch)
    val maximized = sortJoined
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .reduceByKey((left: Long, right: Long) => math.max(left, right))
    TypedActs.tryRun(maximized.plan).isEmpty shouldBe true
    val nested = sortJoined
      .map { case (key, pair) => (key, pair) }
      .reduceByKey((left: (Int, Int), right: (Int, Int)) =>
        (left._1 + right._1, left._2 + right._2),
      )
    PhysicalPlanner.lower(nested.plan).shouldBeEmpty
    TypedActs.tryRun(nested.plan).isEmpty shouldBe true
    val savedNested = EngineConfig.get
    EngineConfig.set(savedNested.copy(columnarExecution = false))
    val rowPairs = nested.collect().toMap
    EngineConfig.set(savedNested)
    nested.collect().toMap shouldBe rowPairs
    rowPairs shouldBe Map(1 -> (20, 30), 2 -> (20, 10))
    val scan = PhysicalOp.Scan(PhysicalOp.Kind.Pairs, Seq.empty)
    val bare =
      PhysicalOp.Project(
        PhysicalOp.TypedJoin(scan, scan, KernelChoice.SortMergeJoin, None, None),
        (row: Int) => row,
      )
    PlanAggregate.reduce(bare, ReducerWitness.NotApplicable, add).isEmpty shouldBe true
    val oneSide = PhysicalOp.Project(
      PhysicalOp
        .TypedJoin(PhysicalOp.Exchange(scan), scan, KernelChoice.SortMergeJoin, None, None),
      (row: Int) => row,
    )
    PlanAggregate.reduce(oneSide, ReducerWitness.NotApplicable, add).isEmpty shouldBe true
    val joined = PhysicalOp.TypedJoin(
      PhysicalOp.Exchange(scan),
      PhysicalOp.Exchange(scan),
      KernelChoice.SortMergeJoin,
      None,
      None,
    )
    val slots = Seq(
      PhysicalOp.Slot.TripleRow,
      PhysicalOp.Slot.TripleKey,
      PhysicalOp.Slot.TripleLeftValue,
      PhysicalOp.Slot.TripleRightValue,
    )
    slots.foreach { slot =>
      val between =
        PhysicalOp.Project(PhysicalOp.Filter(joined, slot, (_: Any) => true), (row: Int) => row)
      val counted = PlanAggregate.count(between).get.shape
      counted should include(s"CountByKey(Exchange(Project(${slot.label}(HashJoin")
      counted should not include "SortMergeJoin"
      val reduced = PlanAggregate.reduce(between, ReducerWitness.NotApplicable, add).get.shape
      reduced should include(s"HashAggregate(Exchange(Project(${slot.label}(HashJoin")
      reduced should not include "SortMergeJoin"
    }
    val broadcast = PhysicalOp.Project(
      PhysicalOp.Filter(
        PhysicalOp
          .TypedJoin(
            scan,
            scan,
            KernelChoice.BroadcastJoin,
            Some(PhysicalOp.BuildSide.Right),
            None,
          ),
        PhysicalOp.Slot.TripleRow,
        (_: Any) => true,
      ),
      (row: Int) => row,
    )
    val broadcastCounted = PlanAggregate.count(broadcast).get.shape
    broadcastCounted should include("FilterTripleRow(HashJoin")
    broadcastCounted should not include "BroadcastJoin"
    broadcastCounted should not include "SortMergeJoin"
    val stacked = PhysicalOp.Project(
      PhysicalOp.Filter(
        PhysicalOp.Filter(joined, PhysicalOp.Slot.TripleLeftValue, (_: Any) => true),
        PhysicalOp.Slot.TripleRow,
        (_: Any) => true,
      ),
      (row: Int) => row,
    )
    val element =
      PhysicalOp.Project(
        PhysicalOp.Filter(joined, PhysicalOp.Slot.Row, (_: Any) => true),
        (row: Int) => row,
      )
    PlanAggregate.reduce(stacked, ReducerWitness.NotApplicable, add).isEmpty shouldBe true
    PlanAggregate.reduce(element, ReducerWitness.NotApplicable, add).isEmpty shouldBe true
    PlanAggregate.count(bare).isEmpty shouldBe true
    PlanAggregate.count(oneSide).isEmpty shouldBe true
    PlanAggregate.count(stacked).isEmpty shouldBe true
    PlanAggregate.count(element).isEmpty shouldBe true
  }

  "a filtered hinted count" should "hash the survivors from the probe" in {
    val (left, right) = joinSides
    val filteredLeft = left
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
    val filteredRight = right
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value < 50)
    val sortCounted = filteredLeft
      .sortMergeJoin(filteredRight)
      .filter { case (_, (leftValue, _)) => leftValue > 10 }
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .countByKey
    // Key 1's left value is 10, so both of its matches drop. Key 2's left value is 20.
    assertProbedCount(sortCounted, Map(2 -> 1))
    CrossEngineShapes.pairChecksum(sortCounted.collect()) shouldBe 63L
    val broadcastCounted = filteredLeft
      .broadcastJoin(filteredRight)
      .filter { case (_, (leftValue, _)) => leftValue > 10 }
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .countByKey
    assertProbedCount(broadcastCounted, Map(2 -> 1))
    val mixedLeft = DatasetPlans.ofIntPairs(Array(1, 1, 2), Array(10, 30, 20), partitions)
    val mixedRight = DatasetPlans.ofIntPairs(Array(1, 1, 2), Array(7, 8, 9), partitions)
    val mixed = mixedLeft
      .sortMergeJoin(mixedRight)
      .filter { case (_, (leftValue, _)) => leftValue > 10 }
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .countByKey
    // Key 1 keeps the two matches whose left value is 30 and drops the two whose left value is 10.
    assertProbedCount(mixed, Map(1 -> 2, 2 -> 1))
    val byLeft = mixedLeft
      .sortMergeJoin(mixedRight)
      .filterJoinLeft(_ > 10)
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .countByKey
    assertProbedCount(byLeft, Map(1 -> 2, 2 -> 1))
    val byKey = mixedLeft
      .sortMergeJoin(mixedRight)
      .filterJoinKey(_ == 1)
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .countByKey
    assertProbedCount(byKey, Map(1 -> 4))
    val byRight = mixedLeft
      .sortMergeJoin(mixedRight)
      .filterJoinRight(_ == 7)
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .countByKey
    assertProbedCount(byRight, Map(1 -> 2))
    val twice = mixedLeft
      .sortMergeJoin(mixedRight)
      .filter { case (_, (leftValue, _)) => leftValue > 10 }
      .filter { case (key, _) => key > 0 }
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .countByKey
    PhysicalPlanner.lower(twice.plan).isEmpty shouldBe true
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(columnarExecution = false))
    val rowTwice = twice.collect().toMap
    EngineConfig.set(saved)
    twice.collect().toMap shouldBe rowTwice
    val reduced = mixedLeft
      .sortMergeJoin(mixedRight)
      .filter { case (_, (leftValue, _)) => leftValue > 10 }
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .reduceByKey((left: Long, right: Long) => left + right)
    val reduceShape = PhysicalPlanner.lower(reduced.plan).get.shape
    reduceShape should include("HashAggregate(Exchange(Project(Filter")
    reduceShape should include("HashJoin")
    reduceShape should not include "SortMergeJoin"
    TypedActs.tryRun(reduced.plan).isDefined shouldBe true
    Task.resetSortMergeJoinRunsForTest()
    val sums = reduced.collect().toMap
    Task.sortMergeJoinRunsForTest shouldBe 0
    sums shouldBe Map(1 -> 60L, 2 -> 20L)
    EngineConfig.set(saved.copy(columnarExecution = false))
    val rowSums = reduced.collect().toMap
    EngineConfig.set(saved)
    sums shouldBe rowSums
  }

  "an unmapped filtered join" should "count keys from the probe tables" in {
    val (left, right) = joinSides
    val filteredLeft = left
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
    val filteredRight = right
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value < 50)
    // Key 3 drops on the key filter. Key 4 stays on the right only. Key 5 stays on the left only.
    assertUnmappedCount(filteredLeft.join(filteredRight).countByKey)
    assertUnmappedCount(filteredLeft.sortMergeJoin(filteredRight).countByKey)
    assertUnmappedCount(filteredLeft.broadcastJoin(filteredRight).countByKey)
    val above = filteredLeft
      .join(filteredRight)
      .filter { case (key, _) => key > 0 }
      .countByKey
    PhysicalPlanner.lower(above.plan).isEmpty shouldBe true
    val longLeft = DatasetPlans.ofLongPairs(Array(1L, 2L), Array(10L, 20L), partitions)
    val longRight = DatasetPlans.ofLongPairs(Array(1L), Array(3L), partitions)
    PhysicalPlanner.lower(longLeft.join(longRight).countByKey.plan).isEmpty shouldBe true
    PhysicalPlanner
      .lower(filteredLeft.leftOuterJoin(filteredRight).countByKey.plan)
      .isEmpty shouldBe true
    val scan = PhysicalOp.Scan(PhysicalOp.Kind.Pairs, Seq.empty)
    val hashed = PhysicalOp.TypedJoin(
      PhysicalOp.Exchange(scan),
      PhysicalOp.Exchange(scan),
      KernelChoice.HashJoin,
      None,
      None,
    )
    PlanAggregate.count(hashed).get.shape shouldBe
      "CountByKey(HashJoin(Exchange(Scan), Exchange(Scan)))"
    PlanAggregate
      .count(PhysicalOp.Filter(hashed, PhysicalOp.Slot.TripleRow, (_: Any) => true))
      .isEmpty shouldBe true
    val oneSide =
      PhysicalOp.TypedJoin(PhysicalOp.Exchange(scan), scan, KernelChoice.SortMergeJoin, None, None)
    PlanAggregate.count(oneSide).isEmpty shouldBe true
    val longScan = PhysicalOp.Scan(PhysicalOp.Kind.LongPairs, Seq.empty)
    val longJoin = PhysicalOp.TypedJoin(
      PhysicalOp.Exchange(longScan),
      PhysicalOp.Exchange(longScan),
      KernelChoice.LongHashJoin,
      None,
      None,
    )
    PlanAggregate.count(longJoin).isEmpty shouldBe true
    val boxed = DatasetPlans
      .fromIterable(Seq(1 -> 10, 2 -> 20, 4 -> 1), partitions)
      .join(DatasetPlans.fromIterable(Seq(1 -> 1, 1 -> 2, 3 -> 9), partitions))
      .countByKey
    val boxedShape = PhysicalPlanner.lower(boxed.plan).get.shape
    boxedShape should include("CountByKey(HashJoin(")
    boxedShape should not include "Project"
    JoinWriteRuns.resetRunsForTest()
    HashCount.resetByKeyForTest()
    val boxedCounts = boxed.collect().toMap
    JoinWriteRuns.runsForTest shouldBe 0L
    HashCount.byKeyCallsForTest shouldBe 0
    boxedCounts shouldBe Map(1 -> 2)
    val boxedSaved = EngineConfig.get
    EngineConfig.set(boxedSaved.copy(columnarExecution = false))
    val boxedRow = boxed.collect().toMap
    EngineConfig.set(boxedSaved)
    boxedCounts shouldBe boxedRow
  }

  "a slot above a hinted triple project" should "count from the probe" in {
    val (left, right) = joinSides
    val filteredLeft = left
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
    val filteredRight = right
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value < 50)
    val sortJoined = filteredLeft.sortMergeJoin(filteredRight)
    val projected = sortJoined.map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
    val keyed = projected.filterKeys((key: Int) => key == 1).countByKey
    val keyedOp = PhysicalPlanner.lower(keyed.plan).get
    keyedOp.shape should include("CountByKey(Exchange(FilterKey(Project(HashJoin")
    keyedOp.shape should not include "SortMergeJoin"
    keyedOp match
      case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, _) =>
        child.schema shouldBe KindTable.IntLong
      case _ => fail(keyedOp.shape)
    TypedActs.tryRun(keyed.plan).isDefined shouldBe true
    Task.resetSortMergeJoinRunsForTest()
    JoinWriteRuns.resetRunsForTest()
    HashCount.resetByKeyForTest()
    val counts = keyed.collect().toMap
    Task.sortMergeJoinRunsForTest shouldBe 0
    JoinWriteRuns.runsForTest shouldBe 0L
    HashCount.byKeyCallsForTest shouldBe 0
    counts shouldBe Map(1 -> 2)
    EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      JoinWriteRuns.resetRunsForTest()
      HashCount.resetByKeyForTest()
      keyed.collect().toMap shouldBe counts
      JoinWriteRuns.runsForTest shouldBe 0L
      HashCount.byKeyCallsForTest shouldBe 0
    finally EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = 8192))
    val savedRow = EngineConfig.get
    EngineConfig.set(savedRow.copy(columnarExecution = false))
    val rowCounts = keyed.collect().toMap
    EngineConfig.set(savedRow)
    counts shouldBe rowCounts
    val valued = projected.filterValues((value: Long) => value > 10L).countByKey
    val valuedOp = PhysicalPlanner.lower(valued.plan).get
    valuedOp.shape should include("CountByKey(Exchange(FilterValue(Project(HashJoin")
    valuedOp.shape should not include "SortMergeJoin"
    JoinWriteRuns.resetRunsForTest()
    HashCount.resetByKeyForTest()
    val valueCounts = valued.collect().toMap
    JoinWriteRuns.runsForTest shouldBe 0L
    HashCount.byKeyCallsForTest shouldBe 0
    valueCounts shouldBe Map(2 -> 1)
    EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      valued.collect().toMap shouldBe valueCounts
    finally EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = 8192))
    EngineConfig.set(savedRow.copy(columnarExecution = false))
    val rowValues = valued.collect().toMap
    EngineConfig.set(savedRow)
    valueCounts shouldBe rowValues
    val broadcast = filteredLeft.broadcastJoin(filteredRight)
    val broadcastKeyed = broadcast
      .map { case (key, (leftValue, _)) => (key, leftValue.toLong) }
      .filterKeys((key: Int) => key == 1)
      .countByKey
    val broadcastShape = PhysicalPlanner.lower(broadcastKeyed.plan).map(_.shape).get
    broadcastShape should include("CountByKey(Exchange(FilterKey(Project(HashJoin")
    broadcastShape should not include "BroadcastJoin"
    broadcastShape should not include "SortMergeJoin"
    JoinWriteRuns.resetRunsForTest()
    broadcastKeyed.collect().toMap shouldBe Map(1 -> 2)
    JoinWriteRuns.runsForTest shouldBe 0L
    val reduced = projected
      .filterKeys((key: Int) => key == 1)
      .reduceByKey((left: Long, right: Long) => left + right)
    PhysicalPlanner.lower(reduced.plan).isEmpty shouldBe true
    reduced.collect().toMap shouldBe Map(1 -> 20L)
    val twice = projected
      .filterKeys((key: Int) => key == 1)
      .filterValues((value: Long) => value > 0L)
      .countByKey
    PhysicalPlanner.lower(twice.plan).isEmpty shouldBe true
    val bare = sortJoined.filterKeys((key: Int) => key == 1).countByKey
    PhysicalPlanner.lower(bare.plan).isEmpty shouldBe true
    val scan = PhysicalOp.Scan(PhysicalOp.Kind.Pairs, Seq.empty)
    val hashed = PhysicalOp.TypedJoin(
      PhysicalOp.Exchange(scan),
      PhysicalOp.Exchange(scan),
      KernelChoice.HashJoin,
      None,
      None,
    )
    val slotted =
      PhysicalOp.Filter(
        PhysicalOp.Project(hashed, (row: Int) => row),
        PhysicalOp.Slot.Key,
        (_: Any) => true,
      )
    PlanAggregate.count(slotted).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(FilterKey(Project(HashJoin(Exchange(Scan), Exchange(Scan))))))",
    )
    PlanAggregate.reduce(slotted, ReducerWitness.NotApplicable, add).isEmpty shouldBe true
    val second = PhysicalOp.Filter(slotted, PhysicalOp.Slot.Value, (_: Any) => true)
    PlanAggregate.count(second).isEmpty shouldBe true
    val oneSide = PhysicalOp.Filter(
      PhysicalOp.Project(
        PhysicalOp
          .TypedJoin(PhysicalOp.Exchange(scan), scan, KernelChoice.SortMergeJoin, None, None),
        (row: Int) => row,
      ),
      PhysicalOp.Slot.Key,
      (_: Any) => true,
    )
    PlanAggregate.count(oneSide).isEmpty shouldBe true
    val calls = new AtomicInteger
    val preds = new AtomicInteger
    val dropped = sortJoined
      .map(dropProjectedKey(calls))
      .filterKeys { (key: Int) =>
        val _ = preds.incrementAndGet()
        key == 2
      }
      .countByKey
    calls.set(0)
    preds.set(0)
    JoinWriteRuns.resetRunsForTest()
    dropped.collect().toMap shouldBe Map(2 -> 1)
    calls.get shouldBe 3
    preds.get shouldBe 1
    JoinWriteRuns.runsForTest shouldBe 0L
    calls.set(0)
    preds.set(0)
    EngineConfig.set(savedRow.copy(columnarExecution = false))
    val rowDropped = dropped.collect().toMap
    EngineConfig.set(savedRow)
    rowDropped shouldBe Map(2 -> 1)
  }

  "a generic value sort" should "decline tryRun and stay off the columnar arm" in {
    val data = filtered(topKeys, topValues)
    val plan = data
      .sortBy(pair => (pair._2, pair._1))(using
        Ordering.Tuple2(using Ordering.Int.reverse, Ordering.Int),
      )
      .plan
    PhysicalPlanner.lower(plan).isEmpty shouldBe true
    PhysicalPlanner.partitioning(plan).isEmpty shouldBe true
    TypedActs.tryRun(plan).isEmpty shouldBe true
  }

  private def assertUnmappedCount(counted: Dataset[(Int, Int)]): Unit =
    val shape = PhysicalPlanner.lower(counted.plan).get.shape
    shape should include("CountByKey(HashJoin(")
    shape should not include "Project"
    shape should not include "SortMergeJoin"
    shape should not include "BroadcastJoin"
    shape should not include "Exchange(HashJoin"
    TypedActs.tryRun(counted.plan).isDefined shouldBe true
    Task.resetSortMergeJoinRunsForTest()
    JoinWriteRuns.resetRunsForTest()
    HashCount.resetByKeyForTest()
    val counts = counted.collect().toMap
    Task.sortMergeJoinRunsForTest shouldBe 0
    JoinWriteRuns.runsForTest shouldBe 0L
    HashCount.byKeyCallsForTest shouldBe 0
    counts shouldBe Map(1 -> 2, 2 -> 1)
    CrossEngineShapes.pairChecksum(counts) shouldBe 96L
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(columnarExecution = false))
    val rowCounts = counted.collect().toMap
    EngineConfig.set(saved)
    counts shouldBe rowCounts
    EngineConfig.set(saved.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      JoinWriteRuns.resetRunsForTest()
      HashCount.resetByKeyForTest()
      Task.resetSortMergeJoinRunsForTest()
      counted.collect().toMap shouldBe counts
      JoinWriteRuns.runsForTest shouldBe 0L
      HashCount.byKeyCallsForTest shouldBe 0
      Task.sortMergeJoinRunsForTest shouldBe 0
    finally EngineConfig.set(saved)

  private def assertProbedCount(
      counted: Dataset[(Int, Int)],
      expected: Map[Int, Int],
  ): Unit =
    val shape = PhysicalPlanner.lower(counted.plan).get.shape
    shape should include("CountByKey(Exchange(Project(Filter")
    shape should include("HashJoin")
    shape should not include "SortMergeJoin"
    shape should not include "BroadcastJoin"
    TypedActs.tryRun(counted.plan).isDefined shouldBe true
    Task.resetSortMergeJoinRunsForTest()
    JoinWriteRuns.resetRunsForTest()
    HashCount.resetByKeyForTest()
    val counts = counted.collect().toMap
    Task.sortMergeJoinRunsForTest shouldBe 0
    JoinWriteRuns.runsForTest shouldBe 0L
    HashCount.byKeyCallsForTest shouldBe 0
    counts shouldBe expected
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(columnarExecution = false))
    val rowCounts = counted.collect().toMap
    EngineConfig.set(saved)
    counts shouldBe rowCounts
    EngineConfig.set(saved.copy(columnarBatchSize = 1))
    try
      ScarletRuntime.get.shuffle.clear()
      JoinWriteRuns.resetRunsForTest()
      HashCount.resetByKeyForTest()
      Task.resetSortMergeJoinRunsForTest()
      counted.collect().toMap shouldBe counts
      JoinWriteRuns.runsForTest shouldBe 0L
      HashCount.byKeyCallsForTest shouldBe 0
      Task.sortMergeJoinRunsForTest shouldBe 0
    finally EngineConfig.set(saved)

  private def filtered(keys: Array[Int], values: Array[Int]): Dataset[(Int, Int)] =
    DatasetPlans
      .ofIntPairs(keys, values, partitions)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)

  /** Key `1` becomes null. The value stays the left int as a long. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Equals",
      "org.wartremover.warts.Null",
    ),
  )
  private def dropProjectedKey(
      calls: AtomicInteger,
  ): ((Int, (Int, Int))) => (Int, Long) = { case (key, (leftValue, _)) =>
    val _ = calls.incrementAndGet()
    val projected: Any = if (key == 1) null else Int.box(key)
    Tuple2(projected, Long.box(leftValue.toLong)).asInstanceOf[(Int, Long)]
  }

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def erased(key: Option[Int], value: Option[Int]): (Int, Int) =
    val left: AnyRef = key match
      case Some(presentKey) => Int.box(presentKey)
      case None => null
    val right: AnyRef = value match
      case Some(presentValue) => Int.box(presentValue)
      case None => null
    Tuple2(left, right).asInstanceOf[(Int, Int)]
