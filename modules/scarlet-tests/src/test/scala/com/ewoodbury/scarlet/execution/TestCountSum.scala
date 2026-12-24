package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{
  ColumnMetrics,
  CountingSink,
  GroupByKey,
  IntPairProject,
}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{IntPairArrays, Partition, Plan}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * `countSumByKey` against the row path.
 *
 * Non-null rows match `groupByKey.map` with the count-and-sum fold. A null key is dropped. A null
 * value is counted and not added. Generic `groupByKey.map` stays `GroupedDecode` and still builds
 * value lists. This operator does not.
 */
class TestCountSum
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport
    with ConfLifecycle:

  private val partitions = 2

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = true,
      ),
    )
    ScarletRuntime.get.shuffle.clear()
    GroupByKey.resetValueListsBuilt()

  "countSumByKey" should "match the row fold on the filter-twogroup fixture" in {
    val data = twogroup()
    GroupByKey.resetValueListsBuilt()
    val rows = ColumnMetrics.withSink(new CountingSink) {
      val found = CrossEngineShapes.twoGroup(data).collect()
      ColumnMetrics.primitiveEncodeCount should be > 0L
      found
    }
    val columnar = pairs(rows)
    GroupByKey.valueListsBuilt shouldBe 0L
    val folded = row {
      pairs {
        data.groupByKey
          .map { case (key, grouped) =>
            val (count, sum) = grouped.iterator.foldLeft((0, 0L)) { case ((count, sum), value) =>
              (count + 1, sum + value.toLong)
            }
            (key, count, sum)
          }
          .collect()
      }
    }
    columnar shouldBe folded
    columnar shouldBe expectedGroups
    CrossEngineShapes.tripleChecksum(rows) shouldBe 11672L
  }

  it should "match the same groups at batch size 1" in {
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarBatchSize = 1, threadPoolSize = 4))
      ScarletRuntime.get.shuffle.clear()
      GroupByKey.resetValueListsBuilt()
      val rows = ColumnMetrics.withSink(new CountingSink) {
        val found = CrossEngineShapes.twoGroup(twogroup()).collect()
        ColumnMetrics.primitiveEncodeCount should be > 0L
        found
      }
      pairs(rows) shouldBe expectedGroups
      GroupByKey.valueListsBuilt shouldBe 0L
      CrossEngineShapes.tripleChecksum(rows) shouldBe 11672L
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
  }

  it should "fold a dense owned scan and a single slot without encoding" in {
    // The grouped path folds the owned scan in place only at or above its fused threshold; a
    // sub-threshold scan interprets and encodes instead. The pattern is repeated past the
    // threshold so the fold, not the interpreter, runs.
    val reps = 11000
    val patternKey = Array(1, 2, 1)
    val patternValue = Array(4, -3, 5)
    val denseKeys = Array.tabulate(reps * 3)(row => patternKey(row % 3))
    val denseValues = Array.tabulate(reps * 3)(row => patternValue(row % 3))
    val dense = DatasetPlans.ofIntPairs(denseKeys, denseValues, partitions)
    PhysicalPlanner.lower(dense.countSumByKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Scan)",
    )
    owned(dense.countSumByKey) shouldBe
      Map(1 -> (2 * reps, 9L * reps), 2 -> (reps, -3L * reps))
    val keyed = dense.filterKeys((key: Int) => key % 2 != 0)
    PhysicalPlanner.lower(keyed.countSumByKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(FilterKey(Scan))",
    )
    owned(keyed.countSumByKey) shouldBe Map(1 -> (2 * reps, 9L * reps))
    val valued = dense.filterValues((value: Int) => value >= 0)
    PhysicalPlanner.lower(valued.countSumByKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(FilterValue(Scan))",
    )
    owned(valued.countSumByKey) shouldBe Map(1 -> (2 * reps, 9L * reps))
  }

  it should "cross an empty owned partition" in {
    // Sized past the fused threshold so the fold runs in place across the empty partition.
    val reps = 11000
    val parts = Seq(
      Partition(
        IntPairArrays.fromOwned(
          Array.fill(reps * 2)(1),
          Array.tabulate(reps * 2)(row => if (row % 2 == 0) then 4 else 5),
        ),
      ),
      Partition(IntPairArrays.fromOwned(Array.empty[Int], Array.empty[Int])),
      Partition(IntPairArrays.fromOwned(Array.fill(reps)(2), Array.fill(reps)(7))),
    )
    val data = DatasetPlans(Plan.Source(parts, Plan.SourceDescriptor.Pairs))
    PhysicalPlanner.lower(data.countSumByKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(Scan)",
    )
    owned(data.countSumByKey) shouldBe
      Map(1 -> (2 * reps, 9L * reps), 2 -> (reps, 7L * reps))
  }

  it should "keep a whole-row filter on the interpreted path" in {
    val data = DatasetPlans
      .ofIntPairs(fixtureKeys, fixtureValues, partitions)
      .filter((pair: (Int, Int)) => pair._1 % 3 != 0 && pair._2 >= 0)
    PhysicalPlanner.lower(data.countSumByKey.plan).map(_.shape) shouldBe Some(
      "WideGroup(FilterRow(Scan))",
    )
    val rows = ColumnMetrics.withSink(new CountingSink) {
      val found = data.countSumByKey.collect()
      ColumnMetrics.primitiveEncodeCount should be > 0L
      found
    }
    pairs(rows) shouldBe expectedGroups
    GroupByKey.valueListsBuilt shouldBe 0L
  }

  it should "leave a generic groupByKey map on GroupedDecode" in {
    val data = DatasetPlans
      .ofIntPairs(Array(1, 2, 1), Array(4, 5, 6), partitions)
      .filterKeys((key: Int) => key % 3 != 0)
    val mapped = data.groupByKey.map { case (key, grouped) => (key, grouped.size) }
    PhysicalPlanner.lower(mapped.plan).map(_.shape) shouldBe Some(
      "GroupedDecode(GroupByKey(Exchange(FilterKey(Scan))))",
    )
  }

  it should "fold mapIntKey without publishing the pair batch" in {
    val data = DatasetPlans.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), partitions)
    val counted = data.mapIntKey((key: Int) => key + 1).countSumByKey
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "WideGroup(MapKey(Scan))",
    )
    val atBatch = (size: Int) => {
      EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      MapIntKey.resetPublishedForTest()
      val rows = ColumnMetrics.withSink(new CountingSink) {
        val found = counted.collect()
        ColumnMetrics.primitiveEncodeCount should be > 0L
        found
      }
      MapIntKey.publishedForTest should be > 0
      pairs(rows)
    }
    val summed = atBatch(8192)
    summed shouldBe Map(2 -> (2, 40L), 3 -> (1, 20L), 4 -> (1, 40L))
    atBatch(1) shouldBe summed
    summed shouldBe row(pairs(counted.collect()))

    MapIntKey.resetPublishedForTest()
    val projected = data.mapIntKey((key: Int) => key + 1).collect().toList.sorted
    MapIntKey.publishedForTest should be > 0
    projected shouldBe List((2, 10), (2, 30), (3, 20), (4, 40))
  }

  it should "fold a pair project without publishing the pair batch" in {
    val data = DatasetPlans.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), partitions)
    val counted = data.map { case (key, value) => (key + 1, value) }.countSumByKey
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "WideGroup(Project(Scan))",
    )
    val atBatch = (size: Int) => {
      EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      IntPairProject.resetPublishedForTest()
      val found = ColumnMetrics.withSink(new CountingSink) {
        val rows = pairs(counted.collect())
        ColumnMetrics.primitiveEncodeCount should be > 0L
        rows
      }
      IntPairProject.publishedForTest should be > 0
      found
    }
    val summed = atBatch(8192)
    summed shouldBe Map(2 -> (2, 40L), 3 -> (1, 20L), 4 -> (1, 40L))
    atBatch(1) shouldBe summed
    summed shouldBe row(pairs(counted.collect()))

    IntPairProject.resetPublishedForTest()
    val projected = data.map { case (key, value) => (key + 1, value) }.collect().toList.sorted
    IntPairProject.publishedForTest should be > 0
    projected shouldBe List((2, 10), (2, 30), (3, 20), (4, 40))
  }

  it should "fold a filtered pair project from the source morsels" in {
    val data = DatasetPlans.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), partitions)
    val counted = data
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .map { case (key, value) => (key % 100, value) }
      .countSumByKey
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "WideGroup(Project(FilterValue(FilterKey(Scan))))",
    )
    val atBatch = (size: Int) => {
      EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      IntPairProject.resetPublishedForTest()
      val found = ColumnMetrics.withSink(new CountingSink) {
        val rows = pairs(counted.collect())
        ColumnMetrics.primitiveEncodeCount should be > 0L
        rows
      }
      IntPairProject.publishedForTest should be > 0
      found
    }
    val summed = atBatch(8192)
    summed shouldBe Map(1 -> (2, 40L), 2 -> (1, 20L))
    atBatch(1) shouldBe summed
    summed shouldBe row(pairs(counted.collect()))
  }

  it should "keep a second pair map and a whole-row filter on the interpreted path" in {
    val data = DatasetPlans.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), partitions)
    val twice = data
      .map { case (key, value) => (key + 1, value) }
      .map { case (key, value) => (key * 2, value) }
      .countSumByKey
    PhysicalPlanner.lower(twice.plan).map(_.shape) shouldBe Some(
      "WideGroup(Project(Project(Scan)))",
    )
    IntPairProject.resetPublishedForTest()
    val doubled = pairs(twice.collect())
    IntPairProject.publishedForTest should be > 0
    doubled shouldBe Map(4 -> (2, 40L), 6 -> (1, 20L), 8 -> (1, 40L))
    doubled shouldBe row(pairs(twice.collect()))

    val whole = data
      .filter((pair: (Int, Int)) => pair._1 % 2 != 0 && pair._2 > 0)
      .map { case (key, value) => (key + 1, value) }
      .countSumByKey
    PhysicalPlanner.lower(whole.plan).map(_.shape) shouldBe Some(
      "WideGroup(Project(FilterRow(Scan)))",
    )
    IntPairProject.resetPublishedForTest()
    val filtered = pairs(whole.collect())
    IntPairProject.publishedForTest should be > 0
    filtered shouldBe Map(2 -> (2, 40L), 4 -> (1, 40L))
    filtered shouldBe row(pairs(whole.collect()))
  }

  it should "drop a null projected key and count a null projected value" in {
    val calls = new AtomicInteger
    val counted = nullPairs().map(shiftNullPair(calls)).countSumByKey
    val expected = Map(
      2 -> (2, 9L),
      6 -> (2, 4L),
      3 -> (1, 0L),
      8 -> (2, 4L),
    )
    val atBatch = (size: Int) => {
      EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      calls.set(0)
      IntPairProject.resetPublishedForTest()
      val found = pairs(counted.collect())
      IntPairProject.publishedForTest should be > 0
      (found, calls.get())
    }
    val (summed, invoked) = atBatch(8192)
    summed shouldBe expected
    invoked shouldBe 9
    atBatch(1) shouldBe (summed, invoked)
    calls.set(0)
    row(pairs(counted.collect())) shouldBe expected
    calls.get() shouldBe invoked

    val valueCalls = new AtomicInteger
    val values = nullValue().map(shiftNullPair(valueCalls, _ * 2)).countSumByKey
    valueCalls.set(0)
    IntPairProject.resetPublishedForTest()
    val columnarValues = pairs(values.collect())
    valueCalls.get() shouldBe 2
    IntPairProject.publishedForTest shouldBe 0
    columnarValues shouldBe Map(2 -> (1, 0L), 8 -> (1, 4L))
    valueCalls.set(0)
    row(pairs(values.collect())) shouldBe columnarValues
    valueCalls.get() shouldBe 2
  }

  it should "fold a filtered mapIntKey from the source columns" in {
    val calls = new AtomicInteger
    val data = DatasetPlans.ofIntPairs(Array(1, 2, 3, 4, 6), Array(10, -1, 20, 0, 5), partitions)
    val counted = data
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
      .mapIntKey { key =>
        calls.incrementAndGet()
        key % 100
      }
      .countSumByKey
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "WideGroup(MapKey(FilterValue(FilterKey(Scan))))",
    )
    calls.set(0)
    MapIntKey.resetPublishedForTest()
    val summed = pairs(counted.collect())
    calls.get() shouldBe 2
    MapIntKey.publishedForTest should be > 0
    summed shouldBe Map(1 -> (1, 10L), 4 -> (1, 0L))
    calls.set(0)
    summed shouldBe row(pairs(counted.collect()))
    calls.get() shouldBe 2

    val valueFirst = data
      .filterValues((value: Int) => value >= 0)
      .filterKeys((key: Int) => key % 3 != 0)
      .mapIntKey((key: Int) => key + 1)
      .countSumByKey
    PhysicalPlanner.lower(valueFirst.plan).map(_.shape) shouldBe Some(
      "WideGroup(MapKey(FilterKey(FilterValue(Scan))))",
    )
    pairs(valueFirst.collect()) shouldBe Map(2 -> (1, 10L), 5 -> (1, 0L))
    pairs(valueFirst.collect()) shouldBe row(pairs(valueFirst.collect()))
  }

  it should "skip a null key and count a null value without publishing the map" in {
    val calls = new AtomicInteger
    val counted = nullPairs().mapIntKey { key =>
      calls.incrementAndGet()
      key + 1
    }.countSumByKey
    val expected = Map(
      2 -> (2, 9L),
      6 -> (2, 4L),
      3 -> (1, 0L),
      8 -> (2, 4L),
    )
    val atBatch = (size: Int) => {
      EngineConfig.set(EngineConfig.get.copy(columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      calls.set(0)
      MapIntKey.resetPublishedForTest()
      val found = pairs(counted.collect())
      MapIntKey.publishedForTest should be > 0
      (found, calls.get())
    }
    val (summed, invoked) = atBatch(8192)
    summed shouldBe expected
    invoked shouldBe 7
    atBatch(1) shouldBe (summed, invoked)
    calls.set(0)
    row(pairs(counted.collect())) shouldBe expected
    calls.get() shouldBe invoked

    val valueCalls = new AtomicInteger
    val values = nullValue().mapIntKey { key =>
      valueCalls.incrementAndGet()
      key * 2
    }.countSumByKey
    valueCalls.set(0)
    MapIntKey.resetPublishedForTest()
    val columnarValues = pairs(values.collect())
    valueCalls.get() shouldBe 2
    MapIntKey.publishedForTest shouldBe 0
    columnarValues shouldBe Map(2 -> (1, 0L), 8 -> (1, 4L))
    valueCalls.set(0)
    row(pairs(values.collect())) shouldBe columnarValues
    valueCalls.get() shouldBe 2
  }

  it should "keep a second map and a whole-row filter on the interpreted path" in {
    val data = DatasetPlans.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), partitions)
    val twice =
      data.mapIntKey((key: Int) => key + 1).mapIntKey((key: Int) => key * 2).countSumByKey
    PhysicalPlanner.lower(twice.plan).map(_.shape) shouldBe Some(
      "WideGroup(MapKey(MapKey(Scan)))",
    )
    MapIntKey.resetPublishedForTest()
    val doubled = pairs(twice.collect())
    MapIntKey.publishedForTest should be > 0
    doubled shouldBe Map(4 -> (2, 40L), 6 -> (1, 20L), 8 -> (1, 40L))
    doubled shouldBe row(pairs(twice.collect()))

    val whole = data
      .filter((pair: (Int, Int)) => pair._1 % 2 != 0 && pair._2 > 0)
      .mapIntKey((key: Int) => key + 1)
      .countSumByKey
    PhysicalPlanner.lower(whole.plan).map(_.shape) shouldBe Some(
      "WideGroup(MapKey(FilterRow(Scan)))",
    )
    MapIntKey.resetPublishedForTest()
    val filtered = pairs(whole.collect())
    MapIntKey.publishedForTest should be > 0
    filtered shouldBe Map(2 -> (2, 40L), 4 -> (1, 40L))
    filtered shouldBe row(pairs(whole.collect()))
  }

  it should "count a null value and drop a null key, on both paths" in {
    val data = nullPairs()
    val counted = data.countSumByKey
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some("WideGroup(Scan)")
    val columnar = pairs(counted.collect())
    val onRows = row(pairs(data.countSumByKey.collect()))
    val expected = Map(
      1 -> (2, 9L),
      5 -> (2, 4L),
      2 -> (1, 0L),
      7 -> (2, 4L),
    )
    columnar shouldBe expected
    onRows shouldBe expected
    CrossEngineShapes.tripleChecksum(data.countSumByKey.collect()) shouldBe 14649L
  }

  private val fixtureKeys = Array(0, 1, 2, 3, 4, 5, 1, 3, 6, 9)
  private val fixtureValues = Array(4, -2, 5, 1, 0, 8, 3, 7, -4, 2)

  private val expectedGroups = Map(1 -> (1, 3L), 2 -> (1, 5L), 4 -> (1, 0L), 5 -> (1, 8L))

  private def twogroup(): Dataset[(Int, Int)] =
    DatasetPlans
      .ofIntPairs(fixtureKeys, fixtureValues, partitions)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)

  /** Columnar groups. An owned scan must not copy the pair arrays. */
  private def owned(counted: Dataset[(Int, Int, Long)]): Map[Int, (Int, Long)] =
    val rows = ColumnMetrics.withSink(new CountingSink) {
      val found = counted.collect()
      ColumnMetrics.primitiveEncodeCount shouldBe 0L
      found
    }
    val columnar = pairs(rows)
    columnar shouldBe row(pairs(counted.collect()))
    columnar

  private def pairs(rows: Iterable[(Int, Int, Long)]): Map[Int, (Int, Long)] =
    rows.map { case (key, count, sum) => key -> (count, sum) }.toMap

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullPairs(): Dataset[(Int, Int)] =
    def cell(key: Any, value: Any): (Any, Any) = (key, value)
    val source = Plan.Source(
      Seq(
        Partition(Seq(cell(1, 4), cell(null, 9), cell(5, 1), cell(1, 5), cell(7, null))),
        Partition(Seq(cell(5, 3), cell(2, null), cell(null, 8), cell(7, 4))),
      ),
    )
    DatasetPlans(source.asInstanceOf[Plan[(Int, Int)]])

  /**
   * A null key stays null, so count-sum drops it. A present key is `bump`. `productElement` keeps
   * a null value, so both paths count it and do not add it. The row path and the pair project call
   * this once per row, including a null key.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Throw",
    ),
  )
  private def shiftNullPair(
      calls: AtomicInteger,
      bump: Int => Int = _ + 1,
  ): ((Int, Int)) => (Int, Int) =
    pair => {
      val _ = calls.incrementAndGet()
      val product = pair.asInstanceOf[Product]
      val key = product.productElement(0) match
        case null => null
        case present: Int => Int.box(bump(present))
        case other => throw new IllegalArgumentException(s"pair map saw $other")
      Tuple2(key, product.productElement(1)).asInstanceOf[(Int, Int)]
    }

  /** One null value. The key stays present, so the key function still runs. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullValue(): Dataset[(Int, Int)] =
    def cell(key: Any, value: Any): (Any, Any) = (key, value)
    val source = Plan.Source(Seq(Partition(Seq(cell(1, null), cell(4, 4)))))
    DatasetPlans(source.asInstanceOf[Plan[(Int, Int)]])
