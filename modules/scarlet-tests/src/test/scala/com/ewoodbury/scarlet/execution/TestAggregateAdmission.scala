package com.ewoodbury.scarlet.execution
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{ColumnPick, Plan, TypedAggregate, TypedKeyValue}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Checksums for the aggregate admissions.
 *
 * The witness is an int-pair scan, a key slot filter, `mapIntKey`, then `reduceByKey`. Its tag is
 * [[KernelChoice.IntHashAggregate]] and its checksum matches the row path. The long and string
 * stacks name their tags and publish a batch. A checksum alone can match after a row rerun.
 * `mapValues` to `Long` lowers. A reducer that does not add longs is an int-long hash aggregate. A
 * filter stack and `countByKey` of that stack stay empty. `countByKey` of the bare map lowers.
 */
class TestAggregateAdmission
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport
    with ConfLifecycle:

  private val saved = originalConf

  override def beforeEach(): Unit =
    EngineConfig.set(saved.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()

  "reduceByKey of a key filter then mapIntKey" should "match the row checksum" in {
    val reduced = DatasetPlans
      .ofIntPairs(Array(1, 2, 1, 3, 2), Array(10, 20, 30, 40, 5), 2)
      .filterKeys((key: Int) => key > 1)
      .mapIntKey((key: Int) => key + 1)
      .reduceByKey[Int, Int](_ + _)
    val root = PhysicalPlanner
      .lower(reduced.plan, QueryContext.compatibility)
      .getOrElse(fail("reduce did not lower"))
    root match
      case PhysicalOp.Agg(_, AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntHash), _) =>
        succeed
      case other => fail(s"expected an int hash aggregate, got $other")
    root.shape shouldBe "HashAggregate(Exchange(MapKey(FilterKey(Scan))))"
    TypedActs.tryRun(reduced.plan).isDefined shouldBe true
    val checksum = CrossEngineShapes.pairChecksum(reduced.collect())
    checksum shouldBe CrossEngineShapes.pairChecksum(row(reduced.collect()))
    println(s"witness checksum $checksum")
  }

  "mapValues to Long" should "publish the widened pairs and sum long addition" in {
    val pairs = DatasetPlans.ofIntPairs(Array(1, 2, 1), Array(10, 20, 5), 2)
    val widened = pairs.mapValues[Int, Int, Long]((value: Int) => value.toLong)
    val stacked = TypedKeyValue.filterSlot(
      TypedKeyValue.filterSlot(widened.plan, ColumnPick.Value, (value: Long) => value > 0L),
      ColumnPick.Key,
      (key: Int) => key > 0,
    )
    val add = (left: Long, right: Long) => left + right
    val keep = (left: Long, _: Long) => left
    published(widened.plan, "IntLongMapValue(Scan)")
    widened.collect().toList shouldBe row(widened.collect().toList)
    val reduced = widened.reduceByKey[Int, Long](add)
    val reducedRoot = published(reduced.plan, "HashAggregate(Exchange(IntLongMapValue(Scan)))")
    reducedRoot match
      case PhysicalOp.Agg(_, AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum), _) =>
        succeed
      case other => fail(s"expected an int-long sum aggregate, got $other")
    reduced.collect().toMap shouldBe row(reduced.collect().toMap)
    PhysicalPlanner.lower(stacked).map(_.shape) shouldBe Some(
      "FilterKey(FilterValue(IntLongMapValue(Scan)))",
    )
    PhysicalPlanner
      .lower(TypedAggregate.count(widened.plan))
      .map(_.shape) shouldBe Some(
      "CountByKey(Exchange(IntLongMapValue(Scan)))",
    )
    PhysicalPlanner.lower(TypedAggregate.count(stacked)).shouldBeEmpty
    PhysicalPlanner.lower(TypedAggregate.reduce(widened.plan, keep)).map(_.shape) shouldBe Some(
      "IntLongHashAggregate(Exchange(IntLongMapValue(Scan)))",
    )
    PhysicalPlanner.lower(TypedAggregate.reduce(stacked, add)).shouldBeEmpty
  }

  "a slot stack above long mapValues" should "match the row path" in {
    val source = DatasetPlans.ofLongPairs(Array(1L, 2L, 1L), Array(10L, 20L, 5L), 2)
    val stacked = source
      .map((pair: (Long, Long)) => (pair._1 + 1L, pair._2))
      .mapValues[Long, Long, Long]((value: Long) => value + 1L)
      .filterKeys((key: Long) => key > 0L)
      .filterValues((value: Long) => value > 0L)
    val counted = stacked.countByKey
    published(
      counted.plan,
      "CountByKey(Exchange(FilterValue(FilterKey(MapValue(Project(Scan))))))",
    )
    counted.collect().toMap shouldBe row(counted.collect().toMap)
    val reduced = stacked.reduceByKey[Long, Long](_ + _)
    published(
      reduced.plan,
      "LongHashAggregate(Exchange(FilterValue(FilterKey(MapValue(Project(Scan))))))",
    )
    reduced.collect().toMap shouldBe row(reduced.collect().toMap)
  }

  "a slot stack above string mapValues" should "match the row path" in {
    val source = DatasetPlans.fromIterable(Seq("red" -> 1, "blue" -> 2, "red" -> 3), 2)
    val stacked = source
      .map((pair: (String, Int)) => (pair._1, pair._2 + 1))
      .mapValues[String, Int, Int]((value: Int) => value + 1)
      .filterKeys((key: String) => key.nonEmpty)
      .filterValues((value: Int) => value > 0)
    val counted = stacked.countByKey
    published(
      counted.plan,
      "CountByKey(Exchange(FilterValue(FilterKey(MapValue(Project(Scan))))))",
    )
    counted.collect().toMap shouldBe row(counted.collect().toMap)
    val reduced = stacked.reduceByKey[String, Int](_ + _)
    published(
      reduced.plan,
      "StringHashAggregate(Exchange(FilterValue(FilterKey(MapValue(Project(Scan))))))",
    )
    reduced.collect().toMap shouldBe row(reduced.collect().toMap)
  }

  /**
   * The lowered root, its shape, and a published batch. A row checksum still matches after
   * [[ColumnarFallback]].
   */
  private def published(plan: Plan[?], shape: String): PhysicalOp =
    val root = PhysicalPlanner
      .lower(plan, QueryContext.compatibility)
      .getOrElse(fail("aggregate did not lower"))
    root.shape shouldBe shape
    TypedActs.tryRun(plan).isDefined shouldBe true
    root
