package com.ewoodbury.scarlet.execution
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.GroupByKey
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{ExecutionService, Plan}
import com.ewoodbury.scarlet.execution.SuiteFixtures.nullKey
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * One map directly above `groupByKey` decodes the grouped batch once.
 *
 * The function still sees `(K, Iterable[V])`. `values` and `take` stay on the row path. Int, long,
 * and string `keys` stay `Key(CountByKey(Exchange(Scan)))`. A second map stays on the row path. A
 * map above a sort stays on the row path. A map above a long join stays on the row path. A map
 * above an int inner join stays the triple project it already was.
 */
class TestGroupedDecode
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport
    with NullIntPair:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 4,
        threadPoolSize = 2,
        defaultPartitions = 4,
      ),
    )
    ScarletRuntime.get.shuffle.clear()
    GroupByKey.resetValueListsBuilt()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(originalConf)
    GroupByKey.resetValueListsBuilt()
    ()

  "a map above int groupByKey" should "match the row path, including a null key and a key seen once" in {
    val source = DatasetPlans.fromIterable(
      Seq(
        (1, 10),
        erased(None, Some(99)),
        (1, 11),
        (2, 20),
        (1, 12),
      ),
      2,
    )
    val grouped = source.groupByKey
    val mapped = grouped.map { case (key, values) => (key, values.toSeq) }

    PhysicalPlanner.lower(mapped.plan).map(_.shape) shouldBe Some(
      "GroupedDecode(GroupByKey(Exchange(Scan)))",
    )
    PhysicalPlanner.partitioning(mapped.plan).map(_.layout) shouldBe Some(
      Layout.GroupedInt(EngineConfig.get.columnarBatchSize),
    )
    PhysicalPlanner.lower(grouped.keys.plan).map(_.shape) shouldBe Some(
      "Key(CountByKey(Exchange(Scan)))",
    )
    PhysicalPlanner.lower(grouped.values.plan).shouldBeEmpty
    TypedActs.tryTake(grouped.plan, 1).shouldBeEmpty
    TypedActs.tryTake(mapped.plan, 1).shouldBeEmpty
    val found = mapped.collect().toMap
    found shouldBe row(mapped.collect().toMap)
    found shouldBe Map(1 -> Seq(10, 11, 12), 2 -> Seq(20))
    found(2) should have size 1
    found.keySet shouldBe Set(1, 2)
    mapped.count() shouldBe row(mapped.count())
  }

  it should "read both the key and the values" in {
    val source = DatasetPlans.ofIntPairs(Array(4, 4, 7), Array(1, 2, 3), 2)
    val mapped = source.groupByKey.map { case (key, values) => (key, values.sum) }

    TypedActs.tryRun(mapped.plan) shouldBe defined
    mapped.collect().toMap shouldBe row(mapped.collect().toMap)
    mapped.collect().toMap shouldBe Map(4 -> 3, 7 -> 3)
  }

  it should "scan the group once" in {
    val calls = new AtomicInteger
    val source = DatasetPlans.ofIntPairs(Array(1, 1, 2, 3), Array(10, 11, 20, 30), 2)
    val grouped = source.filterKeys { (_: Int) =>
      val _ = calls.incrementAndGet()
      true
    }.groupByKey
    val mapped = grouped.map { case (key, values) => (key, values.toSeq) }

    PhysicalPlanner.lower(mapped.plan).map(_.shape) shouldBe Some(
      "GroupedDecode(GroupByKey(Exchange(FilterKey(Scan))))",
    )
    GroupByKey.resetValueListsBuilt()
    calls.set(0)
    val _ = grouped.collect()
    val once = GroupByKey.valueListsBuilt
    calls.get() shouldBe 4
    GroupByKey.resetValueListsBuilt()
    calls.set(0)
    val found = mapped.collect().toMap
    calls.get() shouldBe 4
    GroupByKey.valueListsBuilt shouldBe once
    found shouldBe Map(1 -> Seq(10, 11), 2 -> Seq(20), 3 -> Seq(30))
  }

  "a map above string groupByKey" should "drop a null key and keep a key seen once" in {
    val source = DatasetPlans.fromIterable(Seq("a" -> 1, nullKey(9), "a" -> 2, "b" -> 3), 2)
    val mapped = source.groupByKey.map { case (key, values) => (key, values.toSeq) }

    PhysicalPlanner.lower(mapped.plan).map(_.shape) shouldBe Some(
      "GroupedDecode(GroupByKey(Exchange(Scan)))",
    )
    assertKeys(source.groupByKey.keys)
    val found = mapped.collect().toMap
    found shouldBe row(mapped.collect().toMap)
    found shouldBe Map("a" -> Seq(1, 2), "b" -> Seq(3))
    found("b") should have size 1
  }

  "a map above long groupByKey" should "drop a null key and read the key and the values" in {
    val source = DatasetPlans.fromIterable(
      Seq(
        (1L, 10L),
        erasedLong(None, Some(99L)),
        (1L, 11L),
        (8L, 40L),
      ),
      2,
    )
    val grouped = source.groupByKey
    val mapped = grouped.map { case (key, values) => (key, values.sum) }

    PhysicalPlanner.lower(mapped.plan).map(_.shape) shouldBe Some(
      "GroupedDecode(GroupByKey(Exchange(Scan)))",
    )
    assertKeys(grouped.keys)
    val found = mapped.collect().toMap
    found shouldBe row(mapped.collect().toMap)
    found shouldBe Map(1L -> 21L, 8L -> 40L)
  }

  "a second map" should "stay on the row path" in {
    val twice = DatasetPlans
      .ofIntPairs(Array(1, 1), Array(4, 5), 2)
      .groupByKey
      .map { case (key, values) => (key, values.sum) }
      .map { case (key, total) => key + total }

    PhysicalPlanner.lower(twice.plan).shouldBeEmpty
    twice.collect().toSeq should contain theSameElementsAs Seq(10)
    twice.collect().toSeq should contain theSameElementsAs row(twice.collect().toSeq)
  }

  "a filter above the map" should "stay on the row path" in {
    val filtered = DatasetPlans
      .ofIntPairs(Array(1, 2), Array(4, 5), 2)
      .groupByKey
      .map { case (key, values) => (key, values.sum) }
      .filter { case (_, total) => total > 0 }

    PhysicalPlanner.lower(filtered.plan).shouldBeEmpty
    filtered.collect().toMap shouldBe row(filtered.collect().toMap)
  }

  "a map above a sort" should "stay on the row path" in {
    val mapped = DatasetPlans
      .ofIntPairs(Array(2, 1), Array(20, 10), 2)
      .sortByIntKey
      .map { case (key, value) => (key, value + 1) }

    PhysicalPlanner.lower(mapped.plan).shouldBeEmpty
    mapped.collect().toSeq shouldBe row(mapped.collect().toSeq)
  }

  "a map above an int join" should "stay the triple project" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 2)
    val right = DatasetPlans.ofIntPairs(Array(1, 2), Array(100, 200), 2)
    val mapped = left.join(right).map { case (key, pair) => (key, (pair._1, pair._2)) }

    PhysicalPlanner.lower(mapped.plan).map(_.shape) shouldBe Some(
      "Project(BroadcastJoin(Scan, Scan))",
    )
    mapped.collect().toMap shouldBe row(mapped.collect().toMap)
  }

  "a map above a long join" should "stay on the row path" in {
    val left = DatasetPlans.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 2)
    val right = DatasetPlans.ofLongPairs(Array(1L, 2L), Array(100L, 200L), 2)
    val mapped = left.join(right).map { case (key, pair) => (key, pair._1 + pair._2) }

    PhysicalPlanner.lower(mapped.plan).shouldBeEmpty
    mapped.collect().toMap shouldBe row(mapped.collect().toMap)
  }

  /** Shape, per-partition sequence, and concatenation. Columnar `keys` builds no value lists. */
  private def assertKeys[A](keys: Dataset[A]): Unit =
    PhysicalPlanner.lower(keys.plan).map(_.shape) shouldBe Some(
      "Key(CountByKey(Exchange(Scan)))",
    )
    GroupByKey.resetValueListsBuilt()
    val found = keyPartitions(keys.plan)
    GroupByKey.valueListsBuilt shouldBe 0L
    found shouldBe row(keyPartitions(keys.plan))
    keys.collect().toList shouldBe row(keys.collect().toList)

  private def keyPartitions[A](plan: Plan[A]): Seq[Seq[A]] =
    ExecutionService.get.executePartitions(plan).map(_.data.toSeq)
