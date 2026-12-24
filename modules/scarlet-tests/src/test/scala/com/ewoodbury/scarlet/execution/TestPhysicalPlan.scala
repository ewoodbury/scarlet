package com.ewoodbury.scarlet.execution
import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{BatchCodec, HashJoin, HashReduce, IntPairProject}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan}
import com.ewoodbury.scarlet.execution.schema.KernelChoice
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/** The columnar path lowers physical trees and fuses short element filter/project runs. */
class TestPhysicalPlan
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with IntPairSources
    with ConfLifecycle:

  "an int pipeline" should "fuse four maps into one project loop" in {
    shape(DatasetPlans.fromIterable(Seq(1, 2, 3), 1).map(_ + 1)) shouldBe "Pipeline1(Scan)"
    val calls = new AtomicInteger
    val mapped = DatasetPlans
      .fromIterable(Seq(1, 2, 3), 1)
      .map { value =>
        calls.incrementAndGet()
        value + 1
      }
      .map(_ + 1)
      .map(_ + 1)
      .map(_ + 1)
    shape(mapped) shouldBe "Pipeline4(Scan)"
    calls.get() shouldBe 0
    mapped.collect() shouldBe Seq(5, 6, 7)
    calls.get() shouldBe 3
  }

  it should "fuse a filter and project" in {
    val pipeline = DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2).filter(_ % 2 == 0).map(_ * 10)
    shape(pipeline) shouldBe "Pipeline2(Scan)"
    pipeline.collect() shouldBe Seq(20, 40)
  }

  it should "call each function once per row" in {
    val calls = Array(0, 0, 0, 0)
    val mapped = DatasetPlans
      .fromIterable(Seq(1, 2, 3), 1)
      .map { value =>
        calls(0) += 1
        value + 1
      }
      .map { value =>
        calls(1) += 1
        value + 1
      }
      .filter { value =>
        calls(2) += 1
        value > 0
      }
      .map { value =>
        calls(3) += 1
        value + 1
      }
    shape(mapped) shouldBe "Pipeline4(Scan)"
    mapped.collect() shouldBe Seq(4, 5, 6)
    calls.toSeq shouldBe Seq(3, 3, 3, 3)
  }

  it should "skip the rest of the chain when a filter rejects the row" in {
    val calls = Array(0, 0, 0)
    val mapped = DatasetPlans
      .fromIterable(Seq(-1, 2, -3, 4), 1)
      .filter { value =>
        calls(0) += 1
        value > 0
      }
      .map { value =>
        calls(1) += 1
        value * 10
      }
      .filter { value =>
        calls(2) += 1
        value == 20
      }
    shape(mapped) shouldBe "Pipeline3(Scan)"
    mapped.collect() shouldBe Seq(20)
    calls.toSeq shouldBe Seq(4, 2, 2)
  }

  it should "cut long runs into source-ordered groups of four" in {
    val five = DatasetPlans
      .fromIterable(Seq(1, 2, 3), 1)
      .map(_ + 1)
      .map(_ + 1)
      .map(_ + 1)
      .map(_ + 1)
      .map(_ + 1)
    val six = five.map(_ + 1)

    shape(five) shouldBe "Pipeline5(Scan)"
    shape(six) shouldBe "Pipeline6(Scan)"
    six.collect() shouldBe Seq(7, 8, 9)
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    six.collect() shouldBe Seq(7, 8, 9)
  }

  it should "run later chunks on the values earlier chunks produced" in {
    val mapped = DatasetPlans
      .fromIterable(Seq(1), 1)
      .map(_ + 1)
      .map(_ * 10)
      .map(_ + 2)
      .map(_ * 10)
      .map(_ + 3)
      .map(_ * 10)
    shape(mapped) shouldBe "Pipeline6(Scan)"
    mapped.collect() shouldBe Seq(2230)
  }

  it should "dispatch every two-, three-, and four-step pattern" in {
    assertPatterns(
      DatasetPlans.fromIterable(Seq(-2, -1, 0, 1, 2, 3), 1),
      _.filter(_ > 0),
      _.map(_ + 3),
    )
  }

  "a float pipeline" should "fuse filter and project the way ints do" in {
    val one = DatasetPlans.fromIterable(Seq(-1.5, 0.0, 2.5), 1).map(_ + 1.0)
    shape(one) shouldBe "Pipeline1(Scan)"
    PhysicalPlanner.lower(one.plan).map(_.kind) shouldBe Some(PhysicalOp.Kind.Floats)

    val pipeline =
      DatasetPlans.fromIterable(Seq(-1.5, 0.0, 2.5, 4.0), 2).filter(_ > 0.0).map(_ * 10.0)
    shape(pipeline) shouldBe "Pipeline2(Scan)"
    pipeline.collect() shouldBe Seq(25.0, 40.0)

    val five = DatasetPlans
      .fromIterable(Seq(1.0, 2.0), 1)
      .map(_ + 1.0)
      .map(_ + 1.0)
      .map(_ + 1.0)
      .map(_ + 1.0)
      .map(_ + 1.0)
    shape(five) shouldBe "Pipeline5(Scan)"
    shape(five.map(_ + 1.0)) shouldBe "Pipeline6(Scan)"
  }

  it should "call each function once per row" in {
    val calls = Array(0, 0, 0, 0)
    val mapped = DatasetPlans
      .fromIterable(Seq(1.0, 2.0), 1)
      .map { value =>
        calls(0) += 1
        value + 1.0
      }
      .filter { value =>
        calls(1) += 1
        value > 0.0
      }
      .map { value =>
        calls(2) += 1
        value + 1.0
      }
      .map { value =>
        calls(3) += 1
        value + 1.0
      }
    shape(mapped) shouldBe "Pipeline4(Scan)"
    mapped.collect() shouldBe Seq(4.0, 5.0)
    calls.toSeq shouldBe Seq(2, 2, 2, 2)
  }

  it should "skip the rest of the chain when a filter rejects the row" in {
    val calls = Array(0, 0, 0)
    val mapped = DatasetPlans
      .fromIterable(Seq(-1.0, 2.0, -3.0, 4.0), 1)
      .filter { value =>
        calls(0) += 1
        value > 0.0
      }
      .map { value =>
        calls(1) += 1
        value * 10.0
      }
      .filter { value =>
        calls(2) += 1
        value == 20.0
      }
    shape(mapped) shouldBe "Pipeline3(Scan)"
    mapped.collect() shouldBe Seq(20.0)
    calls.toSeq shouldBe Seq(4, 2, 2)
  }

  it should "run later chunks on the values earlier chunks produced" in {
    val mapped = DatasetPlans
      .fromIterable(Seq(1.0), 1)
      .map(_ + 1.0)
      .map(_ * 10.0)
      .map(_ + 2.0)
      .map(_ * 10.0)
      .map(_ + 3.0)
      .map(_ * 10.0)
    shape(mapped) shouldBe "Pipeline6(Scan)"
    mapped.collect() shouldBe Seq(2230.0)
  }

  it should "dispatch every two-, three-, and four-step pattern" in {
    assertPatterns(
      DatasetPlans.fromIterable(Seq(-1.5, 0.0, 2.5), 1),
      _.filter(_ > 0.0),
      _.map(_ + 3.0),
    )
  }

  it should "leave a 32-bit float on the row path" in {
    val mapped = DatasetPlans.fromIterable(Seq(1.0f, 2.0f), 1).map(_ + 1.0f).map(_ + 1.0f)
    PhysicalPlanner.lower(mapped.plan) shouldBe rowPath
    mapped.collect() shouldBe Seq(3.0f, 4.0f)
  }

  "a pair plan" should "stop a filter at the aggregate" in {
    val reduced = DatasetPlans
      .fromIterable(Seq(1 -> 1, 1 -> 5, 2 -> 0), 1)
      .filterValues[Int, Int](_ > 0)
      .reduceByKey[Int, Int](_ + _)
    shape(reduced) shouldBe "HashAggregate(Exchange(FilterValue(Scan)))"
    reduced.collect().toMap shouldBe Map(1 -> 6)
  }

  it should "name a key filter and a row filter" in {
    val keys = DatasetPlans.fromIterable(Seq(1 -> 1, 2 -> 2), 1).filterKeys[Int, Int](_ == 1)
    shape(keys) shouldBe "FilterKey(Scan)"
    val rows =
      DatasetPlans.fromIterable(Seq(1 -> 1, 2 -> 2), 1).filter((pair: (Int, Int)) => pair._1 == 1)
    shape(rows) shouldBe "FilterRow(Scan)"
  }

  it should "narrow keys and values to an int column and project an int mapValues" in {
    val pairs = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 1)
    shape(pairs.keys) shouldBe "Key(Scan)"
    shape(pairs.values) shouldBe "Value(Scan)"
    shape(pairs.mapValues[Int, Int, Int](_ * 2)) shouldBe "MapValue(Scan)"
    shape(pairs.values.map(_ + 1)) shouldBe "Pipeline1(Value(Scan))"
    PhysicalPlanner.lower(pairs.keys.plan).map(_.kind) shouldBe Some(PhysicalOp.Kind.Ints)
    PhysicalPlanner.lower(pairs.mapValues[Int, Int, Int](_ * 2).plan).map(_.kind) shouldBe Some(
      PhysicalOp.Kind.Pairs,
    )
    PhysicalPlanner.lower(pairs.mapValues[Int, Int, String](_.toString).plan) shouldBe rowPath
  }

  it should "broadcast the right side, keep one batch per probe partition, and sort-merge int pairs" in {
    val probe = DatasetPlans.ofIntPairs(Array(1, 2, 1), Array(10, 20, 11), 3)
    val build = DatasetPlans.ofIntPairs(Array(1, 1), Array(100, 101), 1)
    val broadcast = probe.broadcastJoin(build)
    shape(broadcast) shouldBe "BroadcastJoin(Scan, Scan)"
    val sortMerge = probe.sortMergeJoin(build)
    shape(sortMerge) shouldBe "SortMergeJoin(Exchange(Scan), Exchange(Scan))"
    TypedActs.tryTake(sortMerge.plan, 1).shouldBeEmpty
    val lowered = PhysicalPlanner.lower(sortMerge.plan).getOrElse(fail("sort-merge was refused"))
    intercept[IllegalArgumentException] {
      RunColumns.interpret(lowered, Some(0))
    }.getMessage should include("a partition selector cannot run a join")
    sortMerge.collect() should contain theSameElementsAs probe.shuffleHashJoin(build).collect()

    val parts = TypedActs.tryRun(broadcast.plan).getOrElse(fail("broadcast was refused"))
    parts.length shouldBe 3
    parts.flatMap(_.data) should contain theSameElementsAs probe
      .shuffleHashJoin(build)
      .collect()
      .toSeq

    val emptyProbe = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 3)
    val emptyBuild = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 2)
    val noProbe = TypedActs.tryRun(emptyProbe.broadcastJoin(build).plan).getOrElse {
      fail("empty probe was refused")
    }
    noProbe.length shouldBe 3
    noProbe.foreach(_.data shouldBe empty)
    val noBuild = TypedActs.tryRun(probe.broadcastJoin(emptyBuild).plan).getOrElse {
      fail("empty build was refused")
    }
    noBuild.length shouldBe 3
    noBuild.foreach(_.data shouldBe empty)
  }

  it should "keep the same multiset when either logical input is the build side" in {
    val left = DatasetPlans.fromIterable(Seq(1 -> 10, 1 -> 11, 2 -> 20), 3)
    val right = DatasetPlans.fromIterable(Seq(1 -> 100, 1 -> 101, 3 -> 30), 1)
    val plan = left.broadcastJoin(right).plan
    val lowered = PhysicalPlanner.lower(plan).getOrElse(fail("broadcast was refused"))
    val (leftOp, rightOp) = lowered match
      case PhysicalOp.TypedJoin(
            leftScan,
            rightScan,
            KernelChoice.BroadcastJoin,
            Some(PhysicalOp.BuildSide.Right),
            _,
          ) =>
        (leftScan, rightScan)
      case other => fail(s"planner did not build the right side: $other")

    PhysicalPlanner.partitioning(plan).map(_.numPartitions) shouldBe Some(3)
    PlanInfo
      .infoOf(
        PhysicalOp
          .TypedJoin(
            leftOp,
            rightOp,
            KernelChoice.BroadcastJoin,
            Some(PhysicalOp.BuildSide.Left),
            None,
          ),
      )
      .numPartitions shouldBe 1
    PlanInfo
      .infoOf(
        PhysicalOp
          .TypedJoin(
            leftOp,
            rightOp,
            KernelChoice.BroadcastJoin,
            Some(PhysicalOp.BuildSide.Right),
            None,
          ),
      )
      .numPartitions shouldBe 3

    val expected = left.shuffleHashJoin(right).collect().toSeq
    val builtRight = broadcastRows(leftOp, rightOp, PhysicalOp.BuildSide.Right)
    val builtLeft = broadcastRows(leftOp, rightOp, PhysicalOp.BuildSide.Left)
    builtRight.rows should contain theSameElementsAs expected
    builtLeft.rows should contain theSameElementsAs builtRight.rows
    builtRight.partitions shouldBe 3
    builtLeft.partitions shouldBe 1
  }

  it should "fail a build table above the budget instead of falling back to the row path" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 2)
    val right = DatasetPlans.ofIntPairs(Array(1, 1, 3), Array(100, 101, 30), 1)
    val plan = left.broadcastJoin(right).plan
    val rows = 3
    val estimate = HashJoin.retainedBuildBytes(rows)
    EngineConfig.set(EngineConfig.get.copy(broadcastBuildBudgetBytes = estimate - 1))
    val fromPlanner = intercept[IllegalStateException] {
      TypedActs.tryRun(plan)
    }
    fromPlanner.getMessage shouldBe
      s"broadcast build table retains about $estimate bytes for $rows rows, above the budget of ${estimate - 1} bytes"
    an[IllegalStateException] should be thrownBy left.broadcastJoin(right).collect()
  }

  it should "exchange each join input, including an aggregate input" in {
    val build = DatasetPlans.fromIterable(Seq(1 -> 1, 1 -> 2), 1).reduceByKey[Int, Int](_ + _)
    val probe = DatasetPlans.fromIterable(Seq(1 -> 10), 1)
    val joined = build.join(probe)
    shape(joined) shouldBe
      "BroadcastJoin(HashAggregate(Exchange(Scan)), Scan)"
    joined.collect().toMap shouldBe Map(1 -> ((3, 10)))
  }

  it should "lower a pair map and reduce the projected pairs" in {
    val mapped = DatasetPlans.fromIterable(Seq(1 -> 1, 1 -> 2), 1).map { (key, value) =>
      (key, value + 1)
    }
    shape(mapped) shouldBe "Project(Scan)"
    val reduced = mapped.reduceByKey[Int, Int](_ + _)
    shape(reduced) shouldBe "HashAggregate(Exchange(Project(Scan)))"
    reduced.collect().toMap shouldBe Map(1 -> 5)
  }

  it should "reduce an int pair map without publishing the pair batch" in {
    val source = DatasetPlans.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), 1)
    val mapped = source.map((pair: (Int, Int)) => (pair._1 + 1, pair._2))
    val changed = mapped.reduceByKey[Int, Int](_ + _)
    shape(changed) shouldBe "HashAggregate(Exchange(Project(Scan)))"
    val expected = Map(2 -> 40, 3 -> 20, 4 -> 40)
    val atBatch = (size: Int) => {
      EngineConfig.set(EngineConfig.get.copy(columnarExecution = true, columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      IntPairProject.resetPublishedForTest()
      HashReduce.resetByKeyForTest()
      val found = changed.collect().toMap
      IntPairProject.publishedForTest shouldBe 0
      HashReduce.byKeyCallsForTest shouldBe 0
      found
    }
    atBatch(8192) shouldBe expected
    atBatch(1) shouldBe expected
    atBatch(8192) shouldBe row(changed.collect().toMap)

    IntPairProject.resetPublishedForTest()
    val projected = mapped.collect()
    IntPairProject.publishedForTest should be > 0
    projected.toList.sorted shouldBe List((2, 10), (2, 30), (3, 20), (4, 40))

    val calls = new AtomicInteger
    val nullable = nullIntKeySource()
      .map(shiftNullKey(calls, nullKey = 7))
      .reduceByKey[Int, Int](
        _ + _,
      )
    val nullAt = (size: Int) => {
      EngineConfig.set(EngineConfig.get.copy(columnarExecution = true, columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      calls.set(0)
      val found = nullable.collect().toMap
      (found, calls.get)
    }
    val (nullSums, nullCalls) = nullAt(8192)
    nullSums shouldBe Map(2 -> 9, 3 -> 5, 7 -> 17)
    nullAt(1) shouldBe (nullSums, nullCalls)
    calls.set(0)
    row(nullable.collect().toMap) shouldBe nullSums
    calls.get shouldBe nullCalls

    val valueCalls = new AtomicInteger
    val values =
      nullIntValueSource().map(shiftNullKey(valueCalls, nullKey = 7)).reduceByKey[Int, Int](_ + _)
    val valueAt = (size: Int) => {
      EngineConfig.set(EngineConfig.get.copy(columnarExecution = true, columnarBatchSize = size))
      ScarletRuntime.get.shuffle.clear()
      valueCalls.set(0)
      val found = values.collect().toMap
      (found, valueCalls.get)
    }
    val (valueSums, valueCount) = valueAt(8192)
    // A lone null value stays null. toMap keeps that null on both paths.
    valueSums shouldBe loneNullSums
    valueAt(1) shouldBe (valueSums, valueCount)
    valueCalls.set(0)
    row(values.collect().toMap) shouldBe valueSums
    valueCalls.get shouldBe valueCount
  }

  it should "leave a map into a pair on the row path" in {
    val counted = DatasetPlans
      .fromIterable(Seq(1, 1, 2), 1)
      .map(value => (value, 1))
      .reduceByKey[Int, Int](_ + _)
    PhysicalPlanner.lower(counted.plan) shouldBe rowPath
    counted.collect().toMap shouldBe Map(1 -> 2, 2 -> 1)
  }

  "a string pipeline" should "fuse filter and project" in {
    val mapped = DatasetPlans
      .fromIterable(Seq("aa", "b", "cc"), 1)
      .filter(_.length == 1)
      .map(_.toUpperCase(Locale.ENGLISH))
    shape(mapped) shouldBe "Pipeline2(Scan)"
    mapped.collect() shouldBe Seq("B")
    shape(DatasetPlans.fromIterable(Seq("a", "bb"), 1).filter(_.nonEmpty)) shouldBe "Filter(Scan)"
    shape(
      DatasetPlans.fromIterable(Seq("a"), 1).map(_.toUpperCase(Locale.ENGLISH)),
    ) shouldBe "Pipeline1(Scan)"
  }

  it should "skip the rest of the chain when a filter rejects the row" in {
    val calls = Array(0, 0, 0)
    val mapped = DatasetPlans
      .fromIterable(Seq("a", "bb", "c", "dd"), 1)
      .filter { value =>
        calls(0) += 1
        value.length > 1
      }
      .map { value =>
        calls(1) += 1
        value + "!"
      }
      .filter { value =>
        calls(2) += 1
        value.startsWith("b")
      }
    shape(mapped) shouldBe "Pipeline3(Scan)"
    mapped.collect() shouldBe Seq("bb!")
    calls.toSeq shouldBe Seq(4, 2, 2)
  }

  it should "keep a null the predicate accepts" in {
    val rows = Seq(Some("aa"), None, Some("b")).map(BatchCodec.stringElement)
    val mapped = DatasetPlans
      .fromIterable(rows, 1)
      .filter(text => Option(text).isEmpty || text.length > 1)
      .map { text =>
        Option(text) match
          case Some(value) => value.toUpperCase(Locale.ENGLISH)
          case None => BatchCodec.stringElement(None)
      }
    shape(mapped) shouldBe "Pipeline2(Scan)"
    val columnar = mapped.collect()
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    columnar shouldBe mapped.collect()
  }

  it should "cut long runs into source-ordered groups of four" in {
    val five = DatasetPlans
      .fromIterable(Seq("a", "b"), 1)
      .map(_ + "1")
      .map(_ + "2")
      .map(_ + "3")
      .map(_ + "4")
      .map(_ + "5")
    val six = five.map(_ + "6")
    shape(five) shouldBe "Pipeline5(Scan)"
    shape(six) shouldBe "Pipeline6(Scan)"
    five.collect() shouldBe Seq("a12345", "b12345")
    six.collect() shouldBe Seq("a123456", "b123456")
  }

  it should "dispatch every two-, three-, and four-step pattern" in {
    assertPatterns(
      DatasetPlans.fromIterable(Seq("a", "bb", "ccc"), 1),
      _.filter(_.length > 1),
      _.map(_ + "x"),
    )
  }

  "lowering" should "be empty when columnar execution is off" in {
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val mapped = DatasetPlans.fromIterable(Seq(1, 2), 1).map(_ + 1)
    PhysicalPlanner.lower(mapped.plan) shouldBe rowPath
    mapped.collect() shouldBe Seq(2, 3)
  }

  private def broadcastRows(
      left: PhysicalOp,
      right: PhysicalOp,
      buildSide: PhysicalOp.BuildSide,
  ): BroadcastRows =
    RunColumns.interpret(
      PhysicalOp.TypedJoin(left, right, KernelChoice.BroadcastJoin, Some(buildSide), None),
    ) match
      case Executor.Columns.Triples(parts) =>
        BroadcastRows(parts.flatMap(BatchCodec.decodeIntTriples), parts.length)
      case other => fail(s"broadcast did not return triples: $other")

  private final case class BroadcastRows(rows: Seq[(Int, (Int, Int))], partitions: Int)

  private val rowPath = Option.empty[PhysicalOp]

  private def shape[A](collection: Dataset[A]): String =
    PhysicalPlanner
      .lower(collection.plan)
      .map(_.shape)
      .getOrElse(fail("plan stayed on the row path"))

  private def assertPatterns[A](
      seed: Dataset[A],
      filterStep: Dataset[A] => Dataset[A],
      mapStep: Dataset[A] => Dataset[A],
  ): Unit =
    val pipelines = for
      length <- 2 to 4
      pattern <- 0 until (1 << length)
    yield
      val plan = (0 until length).foldLeft(seed) { (current, index) =>
        if (((pattern >>> index) & 1) == 0) then filterStep(current) else mapStep(current)
      }
      (length, plan)

    pipelines.length shouldBe 28
    pipelines.foreach { (length, plan) =>
      shape(plan) shouldBe s"Pipeline$length(Scan)"
    }
    val columnar = pipelines.map((_, plan) => plan.collect())
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    columnar shouldBe pipelines.map((_, plan) => plan.collect())

  /** Key 5 keeps 4. Key 2 is a lone null, stored as a null reference rather than `0`. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def loneNullSums: Map[Int, Int] =
    Seq(
      Tuple2(Int.box(5), Int.box(4)).asInstanceOf[(Int, Int)],
      Tuple2(Int.box(2), null).asInstanceOf[(Int, Int)],
    ).toMap
