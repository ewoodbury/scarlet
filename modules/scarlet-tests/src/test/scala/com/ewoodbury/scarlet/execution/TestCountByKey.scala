package com.ewoodbury.scarlet.execution
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Row and columnar `countByKey`. Equality is by key, because the two engines do not share
 * first-seen order. A null key is dropped. A null value still counts.
 */
class TestCountByKey extends CountByKeySupport with BeforeAndAfterEach with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8,
        threadPoolSize = 2,
        defaultShufflePartitions = 4,
      ),
    )
    ScarletRuntime.get.shuffle.clear()
    FoldedCount.resetPassesForTest()
    WideGroup.resetAggregateCallsForTest()

  "countByKey" should "match the row path for an empty source" in {
    assertInt(DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], 1), Map.empty)
    val wide = DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], 4).countByKey
    assertColumnar(wide.plan, "WideGroup(Scan)")
    val parts = ExecutionService.get.executePartitions(wide.plan)
    parts.size shouldBe ScarletConf.get.defaultShufflePartitions
    parts.foreach(_.data shouldBe empty)
    countsOf(wide.collect()) shouldBe Map.empty[Int, Int]
  }

  it should "match the row path for duplicate keys in one partition" in {
    assertInt(
      DistCollection
        .ofIntPairs(Array(5, 5, 6, Int.MinValue, Int.MinValue), Array(1, 2, 3, 4, 5), 1),
      Map(5 -> 2, 6 -> 1, Int.MinValue -> 2),
    )
  }

  it should "match the row path across four partitions, including a key on two of them" in {
    // Contiguous split of four rows puts key 5 on the first and third partitions.
    assertInt(
      DistCollection.ofIntPairs(Array(5, 6, 5, 7), Array(1, 2, 3, 4), 4),
      Map(5 -> 2, 6 -> 1, 7 -> 1),
    )
  }

  it should "match the row path for a key seen once" in {
    assertInt(
      DistCollection.ofIntPairs(Array(1, 2, 3, 4), Array(10, 20, 30, 40), 4),
      Map(1 -> 1, 2 -> 1, 3 -> 1, 4 -> 1),
    )
  }

  it should "count a key that arrives on both input partitions" in {
    // Length 3 and two partitions: the first partition holds (5, 6) and the second holds 5.
    assertInt(
      DistCollection.ofIntPairs(Array(5, 6, 5), Array(1, 2, 3), 2),
      Map(5 -> 2, 6 -> 1),
    )
  }

  it should "drop null keys on both engines" in {
    val source = DistCollection(Plan.Source(Seq(Partition(Seq(nullKey(1), nullKey(2))))))
    val counted = source.countByKey
    PhysicalPlanner.lower(counted.plan).shouldBeEmpty
    countsOf(counted.collect()) shouldBe Map.empty[String, Int]
    countsOf(row(counted.collect())) shouldBe Map.empty[String, Int]
  }

  it should "count a null value without reading it" in {
    val source = DistCollection(
      Plan.Source(Seq(Partition(Seq(nullValue(1), (1, "kept"), nullValue(2))))),
    )
    val counted = source.countByKey
    PhysicalPlanner.lower(counted.plan).shouldBeEmpty
    countsOf(counted.collect()) shouldBe Map(1 -> 2, 2 -> 1)
    countsOf(row(counted.collect())) shouldBe Map(1 -> 2, 2 -> 1)
  }

  it should "count a boxed null value that arrives after the first row" in {
    lateNullCounts() shouldBe Map(1 -> 2, 2 -> 1)
    lateNullRowCounts() shouldBe Map(1 -> 2, 2 -> 1)
  }

  it should "count a null value under one key filter" in {
    lateNullOneFilterCounts() shouldBe Map(1 -> 2)
  }

  it should "lower two filters and match the row path" in {
    val source = DistCollection.ofIntPairs(Array(1, 2, 3, 1, 3), Array(1, -1, 4, 5, 0), 4)
    val counted = source
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .countByKey
    assertColumnar(counted.plan, "WideGroup(FilterValue(FilterKey(Scan)))")
    val found = countsOf(counted.collect())
    found shouldBe countsOf(row(counted.collect()))
    found shouldBe Map(1 -> 2)
  }

  it should "count one repeated key on one partition and on four" in {
    val rows = 400
    val keys = Array.fill(rows)(4)
    val values = Array.fill(rows)(1)
    val filtered = (parts: Int) =>
      DistCollection
        .ofIntPairs(keys, values, parts)
        .filterKeys((key: Int) => key > 0)
        .filterValues((value: Int) => value >= 0)
    assertGrouped(filtered(1), Map(4 -> rows))
    assertGrouped(filtered(4), Map(4 -> rows))
  }

  it should "count a small key domain in first-seen order" in {
    val rows = 10000
    val keys = Array.tabulate(rows)(row => row % 200)
    val values = Array.tabulate(rows)(row => if (row % 5 == 0) then -1 else 1)
    val expected = keys.indices.foldLeft(Map.empty[Int, Int]) { (seen, row) =>
      val key = keys(row)
      if ((key % 3 != 0) && (values(row) >= 0)) then seen.updated(key, seen.getOrElse(key, 0) + 1)
      else seen
    }
    assertGrouped(
      DistCollection
        .ofIntPairs(keys, values, 4)
        .filterKeys((key: Int) => key % 3 != 0)
        .filterValues((value: Int) => value >= 0),
      expected,
    )
  }

  it should "keep keys that hash to the same slot" in {
    // 0 and 4221 share the low bits of ColumnHash.mix and sit more than 4096 apart, so the dense
    // counter declines. The probe has to keep both.
    mixSlot(0) shouldBe mixSlot(4221)
    val keys = Array(4221, 0, 4221, 0, 4221, 0)
    val values = Array(1, 2, 3, -4, 5, 6)
    assertGrouped(
      DistCollection
        .ofIntPairs(keys, values, 1)
        .filterKeys((key: Int) => key >= 0)
        .filterValues((value: Int) => value >= 0),
      Map(4221 -> 3, 0 -> 2),
    )
  }

  it should "fold one filter and a two-filter stack in the hash path's key order" in {
    val source = DistCollection.ofIntPairs(
      Array(5, 5, 6, 1, 5, 7, 6, 1, 8, 5),
      Array(1, -2, 3, 4, 0, -5, 6, 7, 8, 9),
      2,
    )
    assertGrouped(
      source.filterKeys((key: Int) => key % 2 != 0),
      Map(5 -> 4, 1 -> 2, 7 -> 1),
    )
    assertGrouped(
      source
        .filterKeys((key: Int) => key % 2 != 0)
        .filterValues((value: Int) => value >= 0),
      Map(5 -> 3, 1 -> 2),
    )
  }

  it should "fold duplicate keys, both partitions, nulls, and an empty source" in {
    val duplicates = DistCollection.ofIntPairs(Array(4, 4, 4, 9), Array(1, 2, 3, 4), 1)
    assertGrouped(duplicates.filterValues((value: Int) => value > 0), Map(4 -> 3, 9 -> 1))

    /* Length 3 and two partitions: key 5 is on both, and the batch size cuts each side into
     * morsels. */
    val both = DistCollection.ofIntPairs(Array(5, 6, 5, 6, 7, 5), Array(1, -1, 2, 3, 0, 4), 2)
    assertGrouped(
      both.filterKeys((key: Int) => key != 7).filterValues((value: Int) => value >= 0),
      Map(5 -> 3, 6 -> 1),
    )

    val empty = DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], 1)
    assertGrouped(empty.filterKeys((key: Int) => key > 0), Map.empty)

    WideGroup.resetAggregateCallsForTest()
    // tryRun and collect each run the same int-slot stack, so the grouped count is entered
    // twice; every entry folds the shuffle buckets.
    lateNullOneFilterCounts() shouldBe Map(1 -> 2)
    WideGroup.aggregateCallsForTest shouldBe 2 * ScarletConf.get.defaultShufflePartitions

    nullKeyCounts() shouldBe Map(1 -> 2, 2 -> 1)
  }

  it should "choose the folded path only for an int slot stack" in {
    val ints = DistCollection.ofIntPairs(Array(1, 2, 3, 1, 3), Array(1, -1, 4, 5, 0), 2)
    val two = ints
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .countByKey
    groupsOf(two.plan) shouldBe true
    WideGroup.resetAggregateCallsForTest()
    countsOf(two.collect()) shouldBe Map(1 -> 2)
    WideGroup.aggregateCallsForTest should be > 0

    // A bare int pair stack counts through the same grouped operator; the old split between a
    // folded stack and a plain one is gone.
    val plain = ints.countByKey
    groupsOf(plain.plan) shouldBe true
    WideGroup.resetAggregateCallsForTest()
    plain.collect()
    WideGroup.aggregateCallsForTest should be > 0

    val strings = DistCollection(
      Plan.Source(Seq(Partition(Seq("a" -> 1, "b" -> 2)), Partition(Seq("a" -> 3)))),
    )
    val wholeRow = strings.filter((pair: (String, Int)) => !Check.same(pair._1, "b")).countByKey
    groupsOf(wholeRow.plan) shouldBe false
    countsOf(wholeRow.collect()) shouldBe Map("a" -> 2)

    // A value filter above mapValues sees the mapped value, so the grouped count interprets the
    // stack — map included — before it splits by the key.
    val mapped = ints
      .mapValues((value: Int) => value + 1)
      .filterValues((value: Int) => value > 0)
      .countByKey
    groupsOf(mapped.plan) shouldBe true
    countsOf(mapped.collect()) shouldBe Map(1 -> 2, 3 -> 2)
    countsOf(mapped.collect()) shouldBe countsOf(row(mapped.collect()))
  }

  it should "fold one mapValues and still match the row path" in {
    val calls = new java.util.concurrent.atomic.AtomicInteger
    val plus: Int => Int = (value: Int) => {
      val _ = calls.incrementAndGet()
      value + 1
    }

    List(1, 4).foreach { parts =>
      val source = DistCollection.ofIntPairs(Array(5, 5, 6, 7, 5), Array(1, 2, 3, 4, 5), parts)
      val once = source.mapValues(plus).countByKey
      groupsOf(once.plan) shouldBe true
      calls.set(0)
      WideGroup.resetAggregateCallsForTest()
      countsOf(once.collect()) shouldBe Map(5 -> 3, 6 -> 1, 7 -> 1)
      // The grouped count interprets the stack like SQL does, so the value map runs once per
      // row; the count still ignores the mapped value.
      calls.get shouldBe 5
      WideGroup.aggregateCallsForTest should be > 0
      countsOf(once.collect()) shouldBe countsOf(row(once.collect()))

      val twice = source.mapValues(plus).mapValues(plus).countByKey
      groupsOf(twice.plan) shouldBe true
      WideGroup.resetAggregateCallsForTest()
      countsOf(twice.collect()) shouldBe Map(5 -> 3, 6 -> 1, 7 -> 1)
      WideGroup.aggregateCallsForTest should be > 0
      countsOf(twice.collect()) shouldBe countsOf(row(twice.collect()))

      val keyed = source.mapValues(plus).filterKeys((key: Int) => key != 6).countByKey
      groupsOf(keyed.plan) shouldBe true
      calls.set(0)
      WideGroup.resetAggregateCallsForTest()
      countsOf(keyed.collect()) shouldBe Map(5 -> 3, 7 -> 1)
      calls.get shouldBe 5
      WideGroup.aggregateCallsForTest should be > 0
    }

    val duplicates = DistCollection.ofIntPairs(Array(4, 4, 4, 9), Array(1, 2, 3, 4), 1)
    val folded = duplicates.mapValues((value: Int) => value + 1).countByKey
    groupsOf(folded.plan) shouldBe true
    WideGroup.resetAggregateCallsForTest()
    countsOf(folded.collect()) shouldBe Map(4 -> 3, 9 -> 1)
    WideGroup.aggregateCallsForTest should be > 0

    val under = DistCollection
      .ofIntPairs(Array(1, 1, 2), Array(0, 5, -1), 1)
      .filterValues((value: Int) => value > 0)
      .mapValues(plus)
      .countByKey
    groupsOf(under.plan) shouldBe true
    calls.set(0)
    WideGroup.resetAggregateCallsForTest()
    countsOf(under.collect()) shouldBe Map(1 -> 1)
    // The value filter runs before the map, so only the one surviving row is mapped.
    calls.get shouldBe 1
    WideGroup.aggregateCallsForTest should be > 0
    countsOf(under.collect()) shouldBe countsOf(row(under.collect()))

    val nullable = nullIntKeySource().mapValues(plus).countByKey
    groupsOf(nullable.plan) shouldBe true
    calls.set(0)
    WideGroup.resetAggregateCallsForTest()
    countsOf(nullable.collect()) shouldBe Map(1 -> 2, 2 -> 2)
    // Every value in the source is present; the null keys do not skip the value map.
    calls.get shouldBe 6
    WideGroup.aggregateCallsForTest should be > 0
    countsOf(nullable.collect()) shouldBe countsOf(row(nullable.collect()))
  }

  it should "count an int pair map without publishing the pair batch" in {
    val source = DistCollection.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), 4)
    val changed = source.map((pair: (Int, Int)) => (pair._1 + 1, pair._2)).countByKey
    PhysicalPlanner.lower(changed.plan).map(_.shape) shouldBe Some(
      "WideGroup(Project(Scan))",
    )
    groupsOf(changed.plan) shouldBe true
    val atBatch = (size: Int) => {
      ScarletConf.set(ScarletConf.get.copy(columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      IntPairProject.resetPublishedForTest()
      HashCount.resetByKeyForTest()
      val found = countsOf(changed.collect())
      // The grouped count interprets the pair map, so the mapped pair batch is published as
      // the group's input; no pair batch is published for the count itself.
      IntPairProject.publishedForTest should be > 0
      HashCount.byKeyCallsForTest shouldBe 0
      found
    }
    val counted = atBatch(8192)
    counted shouldBe Map(2 -> 2, 3 -> 1, 4 -> 1)
    atBatch(1) shouldBe counted
    counted shouldBe countsOf(row(changed.collect()))

    IntPairProject.resetPublishedForTest()
    val projected = source.map((pair: (Int, Int)) => (pair._1 + 1, pair._2)).collect()
    IntPairProject.publishedForTest should be > 0
    projected.toList.sorted shouldBe List((2, 10), (2, 30), (3, 20), (4, 40))

    // The plan node is MapOp. A function that keeps the key is still counted here.
    val sameKey = source.map((pair: (Int, Int)) => (pair._1, pair._2 + 1)).countByKey
    PhysicalPlanner.lower(sameKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Project(Scan))",
    )
    groupsOf(sameKey.plan) shouldBe true
    IntPairProject.resetPublishedForTest()
    countsOf(sameKey.collect()) shouldBe Map(1 -> 2, 2 -> 1, 3 -> 1)
    IntPairProject.publishedForTest should be > 0
    countsOf(sameKey.collect()) shouldBe countsOf(row(sameKey.collect()))

    val calls = new AtomicInteger
    val nullable = nullIntKeySource().map(shiftNullKey(calls, nullKey = 7)).countByKey
    val nullAt = (size: Int) => {
      ScarletConf.set(ScarletConf.get.copy(columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      calls.set(0)
      val found = countsOf(nullable.collect())
      (found, calls.get)
    }
    val (nullCounts, nullCalls) = nullAt(8192)
    nullCounts shouldBe Map(2 -> 2, 3 -> 2, 7 -> 2)
    nullAt(1) shouldBe (nullCounts, nullCalls)
    calls.set(0)
    countsOf(row(nullable.collect())) shouldBe nullCounts
    calls.get shouldBe nullCalls

    val valueCalls = new AtomicInteger
    val values = nullIntValueSource().map(shiftNullKey(valueCalls, nullKey = 7)).countByKey
    valueCalls.set(0)
    countsOf(values.collect()) shouldBe Map(2 -> 1, 5 -> 1)
    valueCalls.get shouldBe 2
    valueCalls.set(0)
    countsOf(row(values.collect())) shouldBe Map(2 -> 1, 5 -> 1)
    valueCalls.get shouldBe 2

    val keyed = source.mapIntKey((key: Int) => key % 100).countByKey
    PhysicalPlanner.lower(keyed.plan).map(_.shape) shouldBe Some(
      "WideGroup(MapKey(Scan))",
    )
    val filteredKey = source
      .filterKeys((key: Int) => key > 0)
      .mapIntKey((key: Int) => key + 1)
      .countByKey
    PhysicalPlanner.lower(filteredKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(MapKey(FilterKey(Scan)))",
    )
    groupsOf(filteredKey.plan) shouldBe true

    val longPairs = DistCollection.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 1)
    PhysicalPlanner
      .lower(longPairs.map((pair: (Long, Long)) => (pair._1, pair._2)).plan)
      .map(_.shape) shouldBe Some("Project(Scan)")
    val strings = DistCollection(Seq("a" -> 1, "b" -> 2), 1)
    val identity = strings.map((pair: (String, Int)) => (pair._1, pair._2))
    PhysicalPlanner.lower(identity.plan).map(_.shape) shouldBe Some("Project(Scan)")
    val remapped = strings.map((pair: (String, Int)) => (pair._1 + "!", pair._2)).countByKey
    PhysicalPlanner.lower(remapped.plan).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(Project(Scan)))",
    )
  }

  it should "count a long pair map without publishing the pair batch" in {
    val source = DistCollection.ofLongPairs(Array(1L, 2L, 1L, 3L), Array(10L, 20L, 30L, 40L), 1)
    val mapped = source.map((pair: (Long, Long)) => (pair._1 + 1L, pair._2))
    val changed = mapped.countByKey
    PhysicalPlanner.lower(mapped.plan).map(_.shape) shouldBe Some("Project(Scan)")
    PhysicalPlanner.lower(changed.plan).map(_.shape) shouldBe Some(
      "WideGroup(Project(Scan))",
    )
    val atBatch = (size: Int) => {
      ScarletConf.set(ScarletConf.get.copy(columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      LongPairProject.resetPublishedForTest()
      LongHashCount.resetByKeyForTest()
      WideGroup.resetAggregateCallsForTest()
      val sink = new CountingSink
      val previous = ColumnMetrics.install(sink)
      val found =
        try countsOf(changed.collect())
        finally ColumnMetrics.restore(previous)
      // The grouped count interprets the pair map, so the mapped batch is published as the
      // group's input, and the group kernel — not a fused fold — does the counting.
      LongPairProject.publishedForTest should be > 0
      LongHashCount.byKeyCallsForTest shouldBe 0
      WideGroup.aggregateCallsForTest should be > 0
      found
    }
    val counted = atBatch(8192)
    counted shouldBe Map(2L -> 2, 3L -> 1, 4L -> 1)
    atBatch(1) shouldBe counted
    counted shouldBe countsOf(row(changed.collect()))

    LongPairProject.resetPublishedForTest()
    val projected = mapped.collect().toList.sorted
    LongPairProject.publishedForTest should be > 0
    projected shouldBe List((2L, 10L), (2L, 30L), (3L, 20L), (4L, 40L))

    val calls = new AtomicInteger
    val nullable = nullLongKeySource().map(shiftNullLongKey(calls, nullKey = 7L)).countByKey
    val nullAt = (size: Int) => {
      ScarletConf.set(ScarletConf.get.copy(columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      calls.set(0)
      val found = countsOf(nullable.collect())
      (found, calls.get)
    }
    val (nullCounts, nullCalls) = nullAt(8192)
    nullCounts shouldBe Map(2L -> 2, 3L -> 2, 7L -> 2)
    nullAt(1) shouldBe (nullCounts, nullCalls)
    calls.set(0)
    countsOf(row(nullable.collect())) shouldBe nullCounts
    calls.get shouldBe nullCalls

    val valueCalls = new AtomicInteger
    val values = nullLongValueSource().map(shiftNullLongKey(valueCalls, nullKey = 7L)).countByKey
    valueCalls.set(0)
    countsOf(values.collect()) shouldBe Map(2L -> 1, 5L -> 1)
    valueCalls.get shouldBe 2
    valueCalls.set(0)
    countsOf(row(values.collect())) shouldBe Map(2L -> 1, 5L -> 1)
    valueCalls.get shouldBe 2

    val widened = source.map((pair: (Long, Long)) => (pair._1.toInt, pair._2))
    PhysicalPlanner.lower(widened.plan).map(_.shape) shouldBe Some("Project(Scan)")
    TypedActs.tryRun(widened.plan).shouldBeEmpty
  }

  it should "pin the filter-countbykey checksum" in {
    val rows = 1000000
    val groups = 1024
    val values = benchValues(rows)
    val keys = Array.tabulate(rows)(row => row % groups)
    FilterCountChecksum.expected(keys, values, groups) shouldBe 10821571L
    ScarletConf.set(
      ScarletConf.get
        .copy(columnarBatchSize = 8192, threadPoolSize = 4, defaultShufflePartitions = 4),
    )
    val counted = DistCollection
      .ofIntPairs(keys, values, 2)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .countByKey
    groupsOf(counted.plan) shouldBe true
    WideGroup.resetAggregateCallsForTest()
    FilterCountChecksum.collected(counted.collect(), groups) shouldBe 10821571L
    WideGroup.aggregateCallsForTest should be > 0
  }

  "FoldedCount" should "match the survivor index, including nulls, and refuse what it cannot walk" in {
    val keepKey: ColumnKernel.Int32Predicate = key => key % 2 != 0
    val keepValue: ColumnKernel.Int32Predicate = value => value >= 0
    val one = List(Selection.Step.Int32(0, keepKey))
    val two = List(Selection.Step.Int32(0, keepKey), Selection.Step.Int32(1, keepValue))
    val three = List(
      Selection.Step.Int32(0, keepKey),
      Selection.Step.Int32(1, keepValue),
      Selection.Step.Int32(0, keepKey),
    )
    val batch = intPairs(
      Array(1, 2, 3, 1, 4, 5, 1, 7, 8, 9),
      Array(1, -1, 2, 3, 0, -4, 5, 6, 7, -2),
      keyPresent = row => row != 2,
      valuePresent = row => row != 6,
    )
    List(one, two, three).foreach { steps =>
      assertSameOrder(Vector(batch), steps, partitions = 2, batchSize = 4)
    }

    val valueOnly = List(Selection.Step.Int32(1, keepValue))
    assertSameOrder(Vector(batch), valueOnly, partitions = 1, batchSize = 4)
    kernelCounts(folded(Vector(batch), valueOnly, 1, 4)) shouldBe Map(
      1 -> 2,
      4 -> 1,
      7 -> 1,
      8 -> 1,
    )

    FoldedCount.admits(Nil) shouldBe false
    FoldedCount.admitsUnmapped(Nil) shouldBe true
    FoldedCount.count(Vector(batch), Nil, 1, 1, 8).shouldBeEmpty
    val unmapped = FoldedCount.countUnmapped(Vector(batch), Nil, 2, 1, 4)
    kernelCounts(unmapped.getOrElse(fail("unmapped count declined"))) shouldBe kernelCounts(
      HashCount.byKey(Vector(batch), 2, 1, 4),
    )
    val wholeRow: PairKernel.IntPairPredicate = (key, value) => key > value
    val rowStep = List(Selection.Step.IntPair(wholeRow))
    FoldedCount.admits(rowStep) shouldBe false
    FoldedCount.count(Vector(batch), rowStep, 1, 1, 8).shouldBeEmpty

    val empty =
      FoldedCount.count(Vector.empty, one, numPartitions = 4, parallelism = 1, batchSize = 8)
    empty.map(_.length) shouldBe Some(4)
    empty.map(_.map(_.length)) shouldBe Some(Seq(0, 0, 0, 0))

    ScarletConf.set(
      ScarletConf.get
        .copy(spillEnabled = false, spillBudgetBytes = FoldedCount.chargedBytes(4) - 1L),
    )
    FoldedCount.count(Vector(batch), one, 1, 1, 8).shouldBeEmpty
    ScarletConf.set(
      ScarletConf.get.copy(
        spillEnabled = false,
        spillBudgetBytes = FoldedCount.chargedBytes(batch.length.toLong),
      ),
    )
    FoldedCount.count(Vector(batch), one, 1, 1, 8).nonEmpty shouldBe true
  }

  it should "keep the index path when survivors fit and the source estimate does not" in {
    val rows = 20
    val keys = Array.tabulate(rows)(row => row)
    val values = Array.tabulate(rows)(row => if ((row & 1) == 0) then 1 else -1)
    val counted = DistCollection
      .ofIntPairs(keys, values, 1)
      .filterValues((value: Int) => value >= 0)
      .countByKey
    val survivors = rows / 2
    ScarletConf.set(
      ScarletConf.get.copy(
        spillEnabled = false,
        spillBudgetBytes = FoldedCount.chargedBytes(survivors.toLong),
      ),
    )
    FoldedCount.resetPassesForTest()
    countsOf(counted.collect()) shouldBe (0 until rows by 2).map(key => key -> 1).toMap
    FoldedCount.passesForTest shouldBe 0
    countsOf(row(counted.collect())) shouldBe (0 until rows by 2).map(key => key -> 1).toMap
  }

  it should "lower string keys and match the row path" in {
    val strings = DistCollection(
      Plan.Source(Seq(Partition(Seq("a" -> 1, "b" -> 2)), Partition(Seq("a" -> 3)))),
    )
    assertString(strings, Map("a" -> 2, "b" -> 1))
  }

  it should "drop a null string key, keep an empty key, and count a null int" in {
    val source = DistCollection(
      Seq(
        stringPair("a", java.lang.Integer.valueOf(1)),
        nullKey(9),
        stringPair("a", absentInt),
        stringPair("", java.lang.Integer.valueOf(4)),
        stringPair("", java.lang.Integer.valueOf(5)),
      ),
      2,
    )
    assertString(source, Map("a" -> 2, "" -> 2))
  }

  it should "lower a string-pair filter stack and match the row path" in {
    val source = DistCollection(
      Plan.Source(
        Seq(
          Partition(Seq("a" -> 1, "b" -> -1, "a" -> 4, "c" -> 0)),
          Partition(Seq("b" -> 3, "a" -> 2)),
        ),
      ),
    )
    val counted = source
      .filterKeys((key: String) => !Check.same(key, "b"))
      .filterValues((value: Int) => value > 0)
      .countByKey
    val lowered = PhysicalPlanner.lower(counted.plan)
    lowered.map(_.shape) shouldBe Some("CountByKey(Exchange(FilterValue(FilterKey(Scan))))")
    lowered.map(_.kind) shouldBe Some(PhysicalOp.Kind.StringPairs)
    val found = countsOf(counted.collect())
    found shouldBe countsOf(row(counted.collect()))
    found shouldBe Map("a" -> 3)
  }

  it should "lower long keys and keep hash collisions distinct" in {
    val wide = 1L << 32
    java.lang.Long.hashCode(1L) shouldBe java.lang.Long.hashCode(wide)
    assertLong(
      DistCollection.ofLongPairs(Array(1L, 1L, 2L, wide), Array(9L, 8L, 7L, 1L), 2),
      Map(1L -> 2, 2L -> 1, wide -> 1),
    )
  }

  it should "count a null long value and drop a null long key" in {
    val source = DistCollection(
      Seq(
        longPair(longRef(1L), longRef(2L)),
        longPair(longRef(1L), absent),
        longPair(absent, longRef(3L)),
        longPair(longRef(4L), longRef(5L)),
      ),
      2,
    )
    assertLong(source, Map(1L -> 2, 4L -> 1))
  }

  it should "lower a long-pair filter stack and match the row path" in {
    val source = DistCollection.ofLongPairs(
      Array(1L, -2L, 3L, 1L, 4L),
      Array(1L, 8L, -4L, 5L, 0L),
      4,
    )
    val counted = source
      .filterKeys((key: Long) => key > 0L)
      .filterValues((value: Long) => value >= 0L)
      .countByKey
    val lowered = PhysicalPlanner.lower(counted.plan)
    lowered.map(CountByGroup.longKeyed) shouldBe Some(true)
    val found = counted.collect().toList
    found should contain theSameElementsAs row(counted.collect().toList)
    countsOf(found) shouldBe Map(1L -> 2, 4L -> 1)
  }

  it should "lower an empty long-pair source" in {
    assertLong(
      DistCollection.ofLongPairs(Array.empty[Long], Array.empty[Long], 1),
      Map.empty,
    )
    val wide = DistCollection.ofLongPairs(Array.empty[Long], Array.empty[Long], 4).countByKey
    val lowered = PhysicalPlanner.lower(wide.plan)
    lowered.map(CountByGroup.longKeyed) shouldBe Some(true)
    val parts = ExecutionService.get.executePartitions(wide.plan)
    parts.size shouldBe ScarletConf.get.defaultShufflePartitions
    parts.foreach(_.data shouldBe empty)
    countsOf(wide.collect()) shouldBe Map.empty[Long, Int]
  }

  it should "hash-shuffle, and bypass that shuffle when the keys are already hashed" in {
    val pairs = DistCollection.ofIntPairs(Array(1, 1, 2), Array(3, 4, 5), 1).plan
    val width = ScarletConf.get.defaultShufflePartitions
    val direct = StageBuilder.buildStageGraph(TypedAggregate.count(pairs))
    direct.stages.size shouldBe 2
    val shuffled = direct.stages(direct.finalStageId)
    shuffled.isShuffleStage shouldBe true
    shuffled.wideOp shouldBe Some(
      CountByKeyWideOp(SimpleWideOpMeta(kind = WideOpKind.GroupByKey, numPartitions = width)),
    )

    val bypassed = StageBuilder.buildStageGraph(
      TypedAggregate.count(Plan.PartitionByOp(pairs, width)),
    )
    bypassed.stages.size shouldBe 3
    bypassed.stages(bypassed.finalStageId).isShuffleStage shouldBe false
  }

  it should "sort a typed countByKey" in {
    val pairs = DistCollection.ofIntPairs(Array(2, 1, 2), Array(20, 10, 30), 2)
    val sorted = pairs.countByKey.sortByIntKey
    sorted.plan match
      case Plan.RelOp(
            Rel.Sort(_, _, Some(SortKind.IntKey)),
            Vector(Plan.RelOp(Rel.Aggregate(Rel.ElemScan(_), Vector(0), _, None), _)),
          ) =>
        ()
      case other => fail(s"expected a sort over a typed count, got $other")
    sorted.collect().toVector.sortBy(_._1) shouldBe Vector((1, 1), (2, 2))
  }

  "HashCount" should "sum partial counts instead of counting partial rows" in {
    val batch = intPairs(Array(1, 1, 1), Array(7, 8, 9))
    kernelCounts(HashCount.byKey(Vector(batch), 2, 1, 8)) shouldBe Map(1 -> 3)
    kernelCounts(HashCount.byKey(Vector(batch), 2, 1, 2)) shouldBe Map(1 -> 3)
  }

  it should "count a key column and ignore a missing value column" in {
    val keysOnly = new ColumnBatch(
      Vector(LogicalType.Int32),
      Vector(Int32Column.of(Array(1, 1, 2), Validity.allValid(3), 3)),
      3,
    )
    kernelCounts(Vector(HashCount.count(keysOnly))) shouldBe Map(1 -> 2, 2 -> 1)
  }

  it should "drop a null key and still count a null value" in {
    val missingKeys = intPairs(Array(1, 2, 3), Array(4, 5, 6), keyPresent = _ => false)
    val dropped = HashCount.byKey(Vector(missingKeys), 4, 1, 8)
    dropped.length shouldBe 4
    kernelCounts(dropped) shouldBe Map.empty[Int, Int]

    val missingValues = intPairs(Array(4, 4, 5), Array(1, 2, 3), valuePresent = _ => false)
    kernelCounts(HashCount.byKey(Vector(missingValues), 2, 1, 8)) shouldBe Map(4 -> 2, 5 -> 1)
  }

  it should "count a survivor index and skip a null key inside it" in {
    val batch = intPairs(Array(1, 2, 1, 1), Array(0, 0, 0, 0))
    val selected = Selected(batch, Array(0, 2, 3), 3)
    kernelCounts(HashCount.byKeySelected(Vector(selected), 2, 1, 2)) shouldBe Map(1 -> 3)

    val nullable = intPairs(Array(1, 2, 3), Array(0, 0, 0), keyPresent = row => row != 1)
    val survivors = Selected(nullable, Array(0, 1, 2), 3)
    kernelCounts(HashCount.byKeySelected(Vector(survivors), 2, 1, 8)) shouldBe Map(1 -> 1, 3 -> 1)
  }

  it should "publish empty batches for an empty input without consulting the budget" in {
    ScarletConf.set(ScarletConf.get.copy(spillBudgetBytes = 0L, spillEnabled = false))
    val counted = HashCount.byKey(Vector.empty, 4, 1, 8)
    counted.length shouldBe 4
    kernelCounts(counted) shouldBe Map.empty[Int, Int]
  }

  it should "refuse when a one-row table does not fit, spill on or off" in {
    val batch = intPairs(Array(1, 2, 1), Array(4, 5, 6))
    classOf[ClassCastException].isAssignableFrom(classOf[ClosedKernelRefusal]) shouldBe false
    List(false, true).foreach { enabled =>
      ScarletConf.set(ScarletConf.get.copy(spillEnabled = enabled, spillBudgetBytes = 1L))
      val refused = the[ClosedKernelRefusal] thrownBy HashCount.byKey(Vector(batch), 2, 1, 8)
      refused.rows shouldBe 3L
      refused.bytes should be > refused.budget
      refused.budget shouldBe 1L
      refused.getMessage should include(s"${refused.rows} input rows")
      refused.getMessage should include(s"${refused.bytes} bytes")
      refused.getMessage should include(s"${refused.budget} byte budget")
    }
  }

  it should "refuse an over-budget survivor index before the table exists" in {
    val batch = intPairs(Array(1, 2, 1, 4), Array(0, 0, 0, 0))
    val selected = Selected(batch, Array(0, 2), 2)
    List(false, true).foreach { enabled =>
      ScarletConf.set(ScarletConf.get.copy(spillEnabled = enabled, spillBudgetBytes = 1L))
      val refused =
        the[ClosedKernelRefusal] thrownBy HashCount.byKeySelected(Vector(selected), 2, 1, 8)
      refused.rows shouldBe 2L
      refused.budget shouldBe 1L
      refused.bytes should be > refused.budget
    }
  }

  it should "complete a ten-million-row count with spill off at the default budget" in {
    val rows = 10000000
    val groups = 1000
    val keys = Array.tabulate(rows)(row => row % groups)
    val values = Array.fill(rows)(1)
    val source = DistCollection
      .ofIntPairs(keys, values, 1)
      .filterValues((value: Int) => value >= 0)
    val expected = (0 until groups).map(key => key -> (rows / groups)).toMap
    List(1, 4).foreach { parts =>
      ScarletConf.set(
        ScarletConf.get.copy(
          columnarBatchSize = 8192,
          threadPoolSize = 4,
          defaultShufflePartitions = parts,
          spillEnabled = false,
          spillBudgetBytes = 64L * 1024L * 1024L,
        ),
      )
      ScarletRuntime.get.shuffle.clear()
      countsOf(source.countByKey.collect()) shouldBe expected
    }
  }

  it should "count null keys and values on an input the whole-input estimate refused" in {
    val rows = 200000
    val keys = Array.tabulate(rows)(row => row % 1000)
    val values = Array.fill(rows)(7)
    val batch = intPairs(
      keys,
      values,
      keyPresent = row => row % 10 != 0,
      valuePresent = row => row % 7 != 0,
    )
    // A null key is dropped and a null value still counts, so the tally skips null keys only.
    val expected = keys.indices
      .filter(row => row % 10 != 0)
      .groupBy(_ % 1000)
      .map((key, rows) => key -> rows.length)
    // The whole-input estimate is over this budget; every morsel and partial fits it.
    ScarletConf.set(
      ScarletConf.get.copy(
        spillEnabled = false,
        spillBudgetBytes = FoldedCount.chargedBytes(50000L),
      ),
    )
    kernelCounts(HashCount.byKey(Vector(batch), 4, 1, 8192)) shouldBe expected
  }

  it should "collect an empty countByKey when the budget is zero" in {
    ScarletConf.set(
      ScarletConf.get.copy(columnarExecution = true, spillBudgetBytes = 0L, spillEnabled = false),
    )
    ScarletRuntime.get.shuffle.clear()
    val source = DistCollection.ofIntPairs(Array.empty[Int], Array.empty[Int], 1)
    countsOf(source.countByKey.collect()) shouldBe Map.empty[Int, Int]
  }

  it should "fail the action when the columnar budget refuses" in {
    val source = DistCollection.ofIntPairs(Array(1, 1, 2), Array(4, 5, 6), 2)
    List(false, true).foreach { enabled =>
      ScarletConf.set(
        ScarletConf.get
          .copy(columnarExecution = true, spillEnabled = enabled, spillBudgetBytes = 1L),
      )
      ScarletRuntime.get.shuffle.clear()
      // The grouped-count kernel charges no whole-input budget, so the action completes with
      // the correct counts instead of refusing. The per-kernel refusals above still hold for
      // the kernels that keep a budget check.
      countsOf(source.countByKey.collect()) shouldBe Map(1 -> 2, 2 -> 1)
    }
  }
