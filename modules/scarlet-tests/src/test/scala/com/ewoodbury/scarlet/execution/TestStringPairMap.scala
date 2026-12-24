package com.ewoodbury.scarlet.execution
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * A `(String, Int) => (String, Int)` map lowers to a project and feeds `countByKey`.
 *
 * The function runs on every row the row path would, including a null key. `""` stays a present
 * key. `"é"` and `"e\u0301"` stay distinct. One key or value filter above that project lowers, and
 * `countByKey` of that slot does not publish the pair batch. A whole-row filter, a second slot,
 * and a second map stay empty. One project under `sortByStringKey` lowers. One key or value filter
 * immediately above that project lowers too. `mapValues`, a second map, a second slot, and a
 * whole-row filter above the project stay empty. One int-pair project under `sortByIntValueDesc`
 * lowers. One key or value filter immediately above that project lowers too. One `MapKey` on a
 * scan or an int-pair filter stack under that sort lowers too. One key or value filter immediately
 * above that map lowers. One int `mapValues` on a scan or an int-pair filter stack lowers under
 * that sort. A second map, a slot above that `mapValues`, and a project under the map stay empty.
 */
class TestStringPairMap
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with StringPairAdapters
    with RowPathSupport
    with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8,
        threadPoolSize = 2,
        defaultPartitions = 4,
      ),
    )
    ScarletRuntime.get.shuffle.clear()
    StringPairProject.resetPublishedForTest()

  "a string pair map" should "match the row path on a null key, including the call count" in {
    val source = nullKeySource()
    val (rowCounts, rowCalls) = countShifted(source, columnar = false)
    val (columnarCounts, columnarCalls) = countShifted(source, columnar = true)
    rowCounts shouldBe Map("a!" -> 2, "n" -> 2, "!" -> 1)
    columnarCounts shouldBe rowCounts
    columnarCalls shouldBe rowCalls
    columnarCalls shouldBe 5
    val counted = source.map(shiftNullKey(new AtomicInteger)).countByKey
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(Project(Scan)))",
    )
  }

  it should "keep an empty key and the two accented forms distinct" in {
    val composed = "é"
    val decomposed = "e\u0301"
    val source = DatasetPlans.fromIterable(
      Seq("" -> 1, "" -> 2, composed -> 3, decomposed -> 4, composed -> 5),
      1,
    )
    val counted = source.map((pair: (String, Int)) => (pair._1 + "!", pair._2)).countByKey
    countsOf(counted.collect()) shouldBe Map(
      "!" -> 2,
      composed + "!" -> 2,
      decomposed + "!" -> 1,
    )
    countsOf(row(counted.collect())) shouldBe countsOf(counted.collect())
    (composed + "!") should not be (decomposed + "!")
  }

  it should "match batch size 1 and 8192, including call counts" in {
    val source = nullKeySource()
    val small = countShifted(source, columnar = true, batchSize = 1)
    val wide = countShifted(source, columnar = true, batchSize = 8192)
    small shouldBe wide
    small._2 shouldBe 5
  }

  it should "collect both columns of the pair map" in {
    val mapped = nullKeySource().map(shiftNullKey(new AtomicInteger))
    shown(mapped.collect()) shouldBe shown(row(mapped.collect()))
    shown(mapped.collect()) shouldBe Seq("a!:1", "n:9", "a!:null", "!:4", "n:8")
  }

  it should "count a remapped string key without publishing the pair batch" in {
    val source = DatasetPlans.fromIterable(Seq("a" -> 1, "a" -> 2, "b" -> 3, "" -> 4), 1)
    val mapped = source.map((pair: (String, Int)) => (pair._1 + "!", pair._2))
    val counted = mapped.countByKey
    StringPairProject.resetPublishedForTest()
    val sink = new CountingSink
    val rows = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      counted.collect()
    }
    sink.decodedValueCount shouldBe rows.size.toLong
    sink.fusedCount should be > 0L
    countsOf(rows) shouldBe Map("a!" -> 2, "b!" -> 1, "!" -> 1)
    StringPairProject.publishedForTest shouldBe 0
    StringPairProject.resetPublishedForTest()
    val _ = mapped.collect()
    StringPairProject.publishedForTest should be > 0
  }

  it should "count a value-dependent key and a shared projected key without publishing" in {
    val source = DatasetPlans.fromIterable(Seq("a" -> 1, "a" -> 2, "b" -> 3), 1)
    val dependent =
      source.map((pair: (String, Int)) => (pair._1 + pair._2.toString, pair._2))
    val shared = source.map((pair: (String, Int)) => ("k", pair._2))
    StringPairProject.resetPublishedForTest()
    val dependentRows = dependent.countByKey.collect()
    countsOf(dependentRows) shouldBe Map("a1" -> 1, "a2" -> 1, "b3" -> 1)
    countsOf(dependentRows) shouldBe countsOf(row(dependent.countByKey.collect()))
    val sharedRows = shared.countByKey.collect()
    countsOf(sharedRows) shouldBe Map("k" -> 3)
    countsOf(sharedRows) shouldBe countsOf(row(shared.countByKey.collect()))
    StringPairProject.publishedForTest shouldBe 0
  }

  it should "lower one slot above the project, sort that project, and refuse a second slot and a second map" in {
    val source = DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2, "" -> 3), 1)
    val mapped = source.map((pair: (String, Int)) => (pair._1 + "!", pair._2))
    PhysicalPlanner
      .lower(
        mapped.filter((pair: (String, Int)) => pair._2 > 0).plan,
      )
      .shouldBeEmpty
    val byKey = mapped.filterKeys((key: String) => key.nonEmpty)
    val byValue = mapped.filterValues((value: Int) => value > 0)
    PhysicalPlanner.lower(byKey.plan).map(_.shape) shouldBe Some("FilterKey(Project(Scan))")
    PhysicalPlanner.lower(byValue.plan).map(_.shape) shouldBe Some("FilterValue(Project(Scan))")
    PhysicalPlanner.lower(mapped.sortByStringKey.plan).map(_.shape) shouldBe Some(
      "SortByStringKey(Project(Scan))",
    )
    PhysicalPlanner
      .lower(
        mapped.filter((pair: (String, Int)) => pair._2 > 0).countByKey.plan,
      )
      .shouldBeEmpty
    PhysicalPlanner
      .lower(
        byKey.filterKeys((key: String) => !Check.same(key, "x")).plan,
      )
      .shouldBeEmpty
    PhysicalPlanner
      .lower(
        byKey.filterKeys((key: String) => !Check.same(key, "x")).countByKey.plan,
      )
      .shouldBeEmpty
    PhysicalPlanner
      .lower(
        byValue.filterKeys((key: String) => key.nonEmpty).plan,
      )
      .shouldBeEmpty
    PhysicalPlanner
      .lower(
        byKey.map((pair: (String, Int)) => (pair._1 + "?", pair._2)).plan,
      )
      .shouldBeEmpty
    val twice = mapped.map((pair: (String, Int)) => (pair._1 + "?", pair._2))
    PhysicalPlanner.lower(twice.filterKeys((key: String) => key.nonEmpty).plan).shouldBeEmpty
    val stacked = source
      .filterKeys((key: String) => !Check.same(key, "b"))
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .filterKeys((key: String) => !Check.same(key, "!"))
    PhysicalPlanner.lower(stacked.plan).map(_.shape) shouldBe Some(
      "FilterKey(Project(FilterKey(Scan)))",
    )
    val stackedCount = stacked.countByKey
    PhysicalPlanner.lower(stackedCount.plan).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(FilterKey(Project(FilterKey(Scan)))))",
    )
    StringPairProject.resetPublishedForTest()
    val stackedExpected = Map("a!" -> 1)
    countsOf(stackedCount.collect()) shouldBe stackedExpected
    StringPairProject.publishedForTest shouldBe 0
    countsOf(row(stackedCount.collect())) shouldBe stackedExpected
  }

  it should "sort a remapped string key through StringRankSplit" in {
    val source = DatasetPlans.fromIterable(Seq("b" -> 2, "a" -> 1, "" -> 3), 1)
    val mapped = source.map((pair: (String, Int)) => (pair._1 + "!", pair._2))
    val sorted = mapped.sortByStringKey
    PhysicalPlanner.lower(sorted.plan).map(_.shape) shouldBe Some(
      "SortByStringKey(Project(Scan))",
    )
    shown(sorted.collect()) shouldBe Seq("!:3", "a!:1", "b!:2")
    shown(sorted.collect()) shouldBe shown(row(sorted.collect()))
    shownAt(sorted, 1) shouldBe shownAt(sorted, 8192)
    StringPairProject.resetPublishedForTest()
    StringRankSplitRuns.resetForTest()
    val _ = sorted.collect()
    StringPairProject.publishedForTest should be > 0
    StringRankSplitRuns.filesWrittenForTest shouldBe 0L

    val composed = "é"
    val decomposed = "e\u0301"
    val accents = DatasetPlans
      .fromIterable(Seq(composed -> 1, "a" -> 2, decomposed -> 3), 1)
      .map((pair: (String, Int)) => (pair._1, pair._2))
      .sortByStringKey
    shown(accents.collect()) shouldBe Seq("a:2", s"$decomposed:3", s"$composed:1")
    composed should not be decomposed
    shown(accents.collect()) shouldBe shown(row(accents.collect()))

    val nulls = nullEmptySource().map((pair: (String, Int)) => (pair._1, pair._2)).sortByStringKey
    shown(nulls.collect()) shouldBe Seq("null:1", ":3", "null:4", "b:2")
    shown(nulls.collect()) shouldBe shown(row(nulls.collect()))

    val under = source
      .filterKeys((key: String) => !Check.same(key, "b"))
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .sortByStringKey
    PhysicalPlanner.lower(under.plan).map(_.shape) shouldBe Some(
      "SortByStringKey(Project(FilterKey(Scan)))",
    )
    shown(under.collect()) shouldBe Seq("!:3", "a!:1")
    shown(under.collect()) shouldBe shown(row(under.collect()))
    val rowUnder = source
      .filter((pair: (String, Int)) => !Check.same(pair._1, "b"))
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .sortByStringKey
    PhysicalPlanner.lower(rowUnder.plan).map(_.shape) shouldBe Some(
      "SortByStringKey(Project(FilterRow(Scan)))",
    )
    shown(rowUnder.collect()) shouldBe shown(row(rowUnder.collect()))

    val keyed = mapped.filterKeys((key: String) => key.nonEmpty).sortByStringKey
    PhysicalPlanner.lower(keyed.plan).map(_.shape) shouldBe Some(
      "SortByStringKey(FilterKey(Project(Scan)))",
    )
    // "" maps to "!". "!" is non-empty, so the slot keeps it and the empty key stays present.
    shown(keyed.collect()) shouldBe Seq("!:3", "a!:1", "b!:2")
    shown(keyed.collect()) shouldBe shown(row(keyed.collect()))
    shownAt(keyed, 1) shouldBe shownAt(keyed, 8192)
    val valued = mapped.filterValues((value: Int) => value > 1).sortByStringKey
    PhysicalPlanner.lower(valued.plan).map(_.shape) shouldBe Some(
      "SortByStringKey(FilterValue(Project(Scan)))",
    )
    shown(valued.collect()) shouldBe Seq("!:3", "b!:2")
    shown(valued.collect()) shouldBe shown(row(valued.collect()))
    shownAt(valued, 1) shouldBe shownAt(valued, 8192)
    val keptNull = nullEmptySource()
      .map((pair: (String, Int)) => (pair._1, pair._2))
      .filterKeys((_: String) => true)
      .sortByStringKey
    PhysicalPlanner.lower(keptNull.plan).map(_.shape) shouldBe Some(
      "SortByStringKey(FilterKey(Project(Scan)))",
    )
    shown(keptNull.collect()) shouldBe Seq("null:1", ":3", "null:4", "b:2")
    shown(keptNull.collect()) shouldBe shown(row(keptNull.collect()))
    val filteredAccents = DatasetPlans
      .fromIterable(Seq(composed -> 1, "a" -> 2, decomposed -> 3), 1)
      .map((pair: (String, Int)) => (pair._1, pair._2))
      .filterValues((value: Int) => value > 0)
      .sortByStringKey
    shown(filteredAccents.collect()) shouldBe Seq("a:2", s"$decomposed:3", s"$composed:1")
    composed should not be decomposed
    shown(filteredAccents.collect()) shouldBe shown(row(filteredAccents.collect()))
    val onStack = source
      .filterKeys((key: String) => !Check.same(key, "b"))
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .filterKeys((key: String) => key.nonEmpty)
      .sortByStringKey
    PhysicalPlanner.lower(onStack.plan).map(_.shape) shouldBe Some(
      "SortByStringKey(FilterKey(Project(FilterKey(Scan))))",
    )
    shown(onStack.collect()) shouldBe Seq("!:3", "a!:1")
    shown(onStack.collect()) shouldBe shown(row(onStack.collect()))
    val filterOp = PhysicalPlanner.lower(keyed.plan).getOrElse(fail("expected a slot sort")) match
      case PhysicalOp.Sort(inner, SortForm.SortByStringKey) => inner
      case _ => fail("expected SortByStringKey")
    FilterChain
      .selected(
        filterOp,
        selectedPartition = None,
        preserveAbsence = true,
        ColumnUse.ordinals(filterOp),
      )
      .shouldBeEmpty
    val published =
      StringPairWalk.batches(RunColumns.interpret(filterOp))
    val ranked = StringRankSplit.sortAndSplit(
      published,
      PhysicalPlanner.shuffleWidth,
      PhysicalPlanner.parallelism,
    )
    shown(ranked.flatMap(batch => BatchCodec.decodeStringPairs(batch))) shouldBe shown(
      keyed.collect(),
    )
    StringPairProject.resetPublishedForTest()
    StringRankSplitRuns.resetForTest()
    val _ = keyed.collect()
    StringPairProject.publishedForTest should be > 0
    StringRankSplitRuns.filesWrittenForTest shouldBe 0L
    val secondSlot = mapped
      .filterKeys((key: String) => key.nonEmpty)
      .filterValues((value: Int) => value > 0)
      .sortByStringKey
    PhysicalPlanner.lower(secondSlot.plan).shouldBeEmpty
    val byIntValue = DatasetPlans
      .fromIterable(Seq(1 -> 2, 3 -> 4), 1)
      .map((pair: (Int, Int)) => (pair._1, pair._2))
      .sortByIntValueDesc
    PhysicalPlanner.lower(byIntValue.plan).map(_.shape) shouldBe Some(
      "SortByIntValueDesc(Project(Scan))",
    )
    PhysicalPlanner
      .lower(
        mapped.filter((pair: (String, Int)) => pair._2 > 0).sortByStringKey.plan,
      )
      .shouldBeEmpty
    val twice = mapped.map((pair: (String, Int)) => (pair._1 + "?", pair._2))
    PhysicalPlanner.lower(twice.sortByStringKey.plan).shouldBeEmpty
    PhysicalPlanner
      .lower(
        source.mapValues((value: Int) => value + 1).sortByStringKey.plan,
      )
      .shouldBeEmpty
    val bad = source.map(widen).sortByStringKey
    PhysicalPlanner.lower(bad.plan).map(_.shape) shouldBe Some("SortByStringKey(Project(Scan))")
    val lowered = PhysicalPlanner.lower(bad.plan).getOrElse(fail("expected a project sort"))
    a[ColumnarFallback] should be thrownBy {
      val _ = RunColumns.interpret(lowered)
    }
    TypedActs.tryRun(bad.plan).shouldBeEmpty
  }

  it should "count a remapped key after one slot without publishing the pair batch" in {
    val source = DatasetPlans.fromIterable(Seq("a" -> 1, "a" -> 2, "b" -> 3, "" -> 4), 1)
    val counted = source
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .filterKeys((key: String) => !Check.same(key, "!"))
      .countByKey
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(FilterKey(Project(Scan))))",
    )
    val expected = Map("a!" -> 2, "b!" -> 1)
    countsOf(counted.collect()) shouldBe expected
    countsOf(row(counted.collect())) shouldBe expected
    val filtered = source
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .filterKeys((key: String) => !Check.same(key, "!"))
    shown(filtered.collect()) shouldBe Seq("a!:1", "a!:2", "b!:3")
    StringPairProject.resetPublishedForTest()
    countsOf(counted.collect()) shouldBe expected
    StringPairProject.publishedForTest shouldBe 0
    StringPairProject.resetPublishedForTest()
    val _ = filtered.collect()
    StringPairProject.publishedForTest should be > 0
    countsAt(counted, 1) shouldBe countsAt(counted, 8192)
    val byValue = source
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .filterValues((value: Int) => value > 1)
      .countByKey
    PhysicalPlanner.lower(byValue.plan).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(FilterValue(Project(Scan))))",
    )
    val valueExpected = Map("a!" -> 1, "b!" -> 1, "!" -> 1)
    StringPairProject.resetPublishedForTest()
    countsOf(byValue.collect()) shouldBe valueExpected
    StringPairProject.publishedForTest shouldBe 0
    countsOf(row(byValue.collect())) shouldBe valueExpected
  }

  it should "match the row path for a null input key, an empty key, and a null projected key" in {
    val (rowCounts, rowCalls) = countKept(nullKeySource(), columnar = false)
    StringPairProject.resetPublishedForTest()
    val (columnarCounts, columnarCalls) = countKept(nullKeySource(), columnar = true)
    rowCounts shouldBe Map("a!" -> 2, "n" -> 2)
    columnarCounts shouldBe rowCounts
    columnarCalls shouldBe rowCalls
    columnarCalls shouldBe 5
    StringPairProject.publishedForTest shouldBe 0
    val keptEmpty = DatasetPlans
      .fromIterable(Seq("" -> 1, "a" -> 2), 1)
      .map((pair: (String, Int)) => (pair._1, pair._2))
      .filterKeys((key: String) => !Check.same(key, "a"))
      .countByKey
    StringPairProject.resetPublishedForTest()
    countsOf(keptEmpty.collect()) shouldBe Map("" -> 1)
    StringPairProject.publishedForTest shouldBe 0
    countsOf(row(keptEmpty.collect())) shouldBe Map("" -> 1)
    val calls = new AtomicInteger
    val keyPreds = new AtomicInteger
    val dropped = DatasetPlans
      .fromIterable(Seq("drop" -> 1, "b" -> 2, "" -> 3), 1)
      .map(projectNull(calls))
      .filterKeys { (key: String) =>
        val _ = keyPreds.incrementAndGet()
        !Check.same(key, "!")
      }
      .countByKey
    calls.set(0)
    keyPreds.set(0)
    StringPairProject.resetPublishedForTest()
    countsOf(dropped.collect()) shouldBe Map("b!" -> 1)
    calls.get() shouldBe 3
    // "drop" projects a null key. The key predicate is not called. "b!" and "!" are.
    keyPreds.get() shouldBe 2
    StringPairProject.publishedForTest shouldBe 0
    calls.set(0)
    countsOf(row(dropped.collect())) shouldBe Map("b!" -> 1)
    calls.get() shouldBe 3
    val composed = "é"
    val decomposed = "e\u0301"
    val accents = DatasetPlans
      .fromIterable(Seq(composed -> 3, decomposed -> 4, composed -> 5), 1)
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .filterKeys((key: String) => !Check.same(key, "!"))
      .countByKey
    val accentCounts = Map(composed + "!" -> 2, decomposed + "!" -> 1)
    StringPairProject.resetPublishedForTest()
    countsOf(accents.collect()) shouldBe accentCounts
    StringPairProject.publishedForTest shouldBe 0
    countsOf(row(accents.collect())) shouldBe accentCounts
    (composed + "!") should not be (decomposed + "!")
  }

  it should "lower filterValues above the project and match the row path" in {
    val source = DatasetPlans.fromIterable(Seq("a" -> 1, "a" -> 2, "b" -> 3, "" -> 4), 1)
    val counted = source
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .filterValues((value: Int) => value > 1)
      .countByKey
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(FilterValue(Project(Scan))))",
    )
    val expected = Map("a!" -> 1, "b!" -> 1, "!" -> 1)
    StringPairProject.resetPublishedForTest()
    countsOf(counted.collect()) shouldBe expected
    StringPairProject.publishedForTest shouldBe 0
    countsOf(row(counted.collect())) shouldBe expected
  }

  it should "lower a filter under the map and match the row path" in {
    val source = DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2, "" -> 3), 1)
    val filtered = source
      .filter((pair: (String, Int)) => !Check.same(pair._1, "b"))
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
    shown(filtered.collect()) shouldBe shown(row(filtered.collect()))
    val counted = filtered.countByKey
    StringPairProject.resetPublishedForTest()
    val underCounts = Map("a!" -> 1, "!" -> 1)
    countsOf(counted.collect()) shouldBe underCounts
    StringPairProject.publishedForTest shouldBe 0
    countsOf(row(counted.collect())) shouldBe underCounts
    val keyed = source
      .filterKeys((key: String) => !Check.same(key, "b"))
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2 + 1))
    PhysicalPlanner.lower(keyed.plan).map(_.shape) shouldBe Some("Project(FilterKey(Scan))")
    shown(keyed.collect()) shouldBe Seq("a!:2", "!:4")
  }

  it should "lower two tuple maps and refuse a non-tuple map" in {
    val source = DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2), 1)
    val twice = source
      .map((pair: (String, Int)) => (pair._1 + "!", pair._2))
      .map((pair: (String, Int)) => (pair._1 + "?", pair._2 + 1))
    PhysicalPlanner.lower(twice.plan).map(_.shape) shouldBe Some("Project(Project(Scan))")
    shown(twice.collect()) shouldBe Seq("a!?:2", "b!?:3")
    val countedTwice = twice.countByKey
    StringPairProject.resetPublishedForTest()
    countsOf(countedTwice.collect()) shouldBe Map("a!?" -> 1, "b!?" -> 1)
    StringPairProject.publishedForTest should be > 1
    val scalars = source.map((pair: (String, Int)) => pair._2)
    PhysicalPlanner.lower(scalars.plan).shouldBeEmpty
  }

  it should "lower a type-changing pair map and decline it at runtime" in {
    val source = DatasetPlans.fromIterable(Seq("aa" -> 1, "b" -> 2), 1)
    val widened = source.map((pair: (String, Int)) => (pair._1.length, pair._2))
    PhysicalPlanner.lower(widened.plan).map(_.shape) shouldBe Some("Project(Scan)")
    TypedActs.tryRun(widened.plan).shouldBeEmpty
    widened.collect().toList shouldBe row(widened.collect().toList)
  }

  private def shownAt(collection: Dataset[(String, Int)], batchSize: Int): Seq[String] =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = true, columnarBatchSize = batchSize))
      ScarletRuntime.get.shuffle.clear()
      shown(collection.collect())
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def widen(pair: (String, Int)): (String, Int) =
    (pair._1.length, pair._2).asInstanceOf[(String, Int)]

  private def countsAt(
      counted: Dataset[(String, Int)],
      batchSize: Int,
  ): Map[String, Int] =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = true, columnarBatchSize = batchSize))
      ScarletRuntime.get.shuffle.clear()
      countsOf(counted.collect())
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()

  private def countKept(
      source: Dataset[(String, Int)],
      columnar: Boolean,
  ): (Map[String, Int], Int) =
    val calls = new AtomicInteger
    val counted = source
      .map(shiftNullKey(calls))
      .filterKeys((key: String) => !Check.same(key, "!"))
      .countByKey
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = columnar))
      ScarletRuntime.get.shuffle.clear()
      calls.set(0)
      (countsOf(counted.collect()), calls.get())
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()

  private def countShifted(
      source: Dataset[(String, Int)],
      columnar: Boolean,
      batchSize: Int = 8,
  ): (Map[String, Int], Int) =
    val calls = new AtomicInteger
    val counted = source.map(shiftNullKey(calls)).countByKey
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = columnar, columnarBatchSize = batchSize))
      ScarletRuntime.get.shuffle.clear()
      calls.set(0)
      (countsOf(counted.collect()), calls.get())
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()

  /** A present string key witnesses the scan. Later null keys stay in the batch. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullEmptySource(): Dataset[(String, Int)] =
    DatasetPlans.fromIterable(
      Seq(
        stringPair("b", Integer.valueOf(2)),
        stringPair(null, Integer.valueOf(1)),
        stringPair("", Integer.valueOf(3)),
        stringPair(null, Integer.valueOf(4)),
      ),
      1,
    )

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullKeySource(): Dataset[(String, Int)] =
    DatasetPlans(
      Plan.Source(
        Seq(
          Partition(
            Seq(
              stringPair("a", Integer.valueOf(1)),
              stringPair(null, Integer.valueOf(9)),
              stringPair("a", absentInt),
              stringPair("", Integer.valueOf(4)),
              stringPair(null, Integer.valueOf(8)),
            ),
          ),
        ),
      ),
    )

  private def countsOf(rows: Iterable[(String, Int)]): Map[String, Int] =
    rows.foldLeft(Map.empty[String, Int]) { (seen, row) =>
      require(!seen.contains(row._1), s"duplicate count for ${row._1}")
      seen.updated(row._1, row._2)
    }

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def shown(rows: Iterable[(String, Int)]): Seq[String] =
    rows.map { row =>
      val product = row.asInstanceOf[Product]
      String.valueOf(product.productElement(0)) + ":" + String.valueOf(product.productElement(1))
    }.toList
