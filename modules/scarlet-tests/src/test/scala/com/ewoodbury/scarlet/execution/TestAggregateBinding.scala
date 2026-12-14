package com.ewoodbury.scarlet.execution
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.PlanInfo.{Operator, ReducerWitness}
import com.ewoodbury.scarlet.execution.schema.KernelChoice
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * The three aggregate parents lower through [[PhysicalPlanner.lower]]: the root shape and the
 * stored form pin the kernel [[AggregateBinding]] chose, and a plan that stays [[scala.None]] is
 * one the binder refused. A slot filter is peeled only when selection steps exist; `countByKey`
 * keeps today's root, which still holds the filter. Two binder-only facts stay: the key filter
 * over an int-long project is not asked for the project underneath, and a reduce over the join's
 * three columns has no arm. Neither is a root shape.
 */
class TestAggregateBinding extends AnyFlatSpec with Matchers:

  private val pairs: Plan[(Int, Int)] = Plan.Source(
    Seq(Partition(Seq(1 -> 10)), Partition(Seq(2 -> 20))),
  )
  private val rightPairs: Plan[(Int, Int)] = Plan.Source(
    Seq(Partition(Seq(1 -> 100)), Partition(Seq(2 -> 200))),
  )
  private val longPairs: Plan[(Long, Long)] =
    DistCollection.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 2).plan
  private val stringPairs: Plan[(String, Int)] = Plan.Source(
    Seq(Partition(Seq("red" -> 1))),
  )

  private val joined: Plan[(Int, (Int, Int))] =
    TypedJoin.inner(pairs, rightPairs, TypedJoin.hint(None))
  private val projected: Plan[(Int, Long)] = Plan.MapOp(
    joined,
    (row: (Int, (Int, Int))) => (row._1, row._2._1.toLong),
  )
  private val keyAboveProject: Plan[(Int, Long)] =
    TypedKeyValue.filterSlot(projected, ColumnPick.Key, (key: Int) => key > 0)
  private val addLongs: (Long, Long) => Long = (left, right) => left + right

  "countByKey" should "keep today's root when the binder tag matches" in {
    val plan = TypedAggregate.count(pairs)
    val root = lowered(plan)
    root.shape shouldBe "CountByKey(Exchange(Scan))"
  }

  it should "keep a compiled key filter on today's count" in {
    val filtered = TypedKeyValue.filterSlot(pairs, ColumnPick.Key, (key: Int) => key > 0)
    val plan = TypedAggregate.count(filtered)
    lowered(plan).shape shouldBe "CountByKey(Exchange(FilterKey(Scan)))"
  }

  it should "keep a key filter over an int-long project on today's count" in {
    PlanAggregate
      .choiceFor(
        lowered(keyAboveProject),
        Operator.CountByKey,
        ReducerWitness.NotApplicable,
      )
      .shouldBeEmpty
    lowered(TypedAggregate.count(keyAboveProject)).shape shouldBe
      "CountByKey(Exchange(FilterKey(Project(HashJoin(Exchange(Scan), Exchange(Scan))))))"
  }

  it should "refuse a slot stack above an int-long project" in {
    val values =
      TypedKeyValue.filterSlot(projected, ColumnPick.Value, (value: Long) => value >= 0L)
    val stacked = TypedKeyValue.filterSlot(values, ColumnPick.Key, (key: Int) => key > 0)
    PhysicalPlanner.lower(TypedAggregate.count(stacked)).shouldBeEmpty
  }

  it should "tag count-through-probe from the join binder" in {
    val plan = TypedAggregate.count(joined)
    val child = lowered(joined)
    PlanAggregate
      .choiceFor(
        child,
        Operator.ReduceByKey,
        ReducerWitness.AddsLongs,
      )
      .shouldBeEmpty
    val root = lowered(plan)
    root.shape shouldBe "CountByKey(HashJoin(Exchange(Scan), Exchange(Scan)))"
    root match
      case PhysicalOp.Agg(
            PhysicalOp.TypedJoin(_, _, KernelChoice.HashJoin, _, _),
            AggForm.CountByKey,
            _,
          ) =>
        succeed
      case other => fail(s"expected count-through-probe, got $other")
  }

  "reduceByKey" should "tag an int-long project only when the reducer adds longs" in {
    val summed = lowered(TypedAggregate.reduce(projected, addLongs))
    summed.shape shouldBe
      "HashAggregate(Exchange(Project(HashJoin(Exchange(Scan), Exchange(Scan)))))"
    summed match
      case PhysicalOp.Agg(_, AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum), _) =>
        succeed
      case other => fail(s"expected an int-long sum aggregate, got $other")
    val longest = (left: Long, right: Long) => math.max(left, right)
    PhysicalPlanner.lower(TypedAggregate.reduce(projected, longest)).shouldBeEmpty
  }

  it should "refuse a key filter over an int-long project" in {
    PhysicalPlanner.lower(TypedAggregate.reduce(keyAboveProject, addLongs)).shouldBeEmpty
  }

  it should "keep a filtered int reduce and a probe sum" in {
    val filtered = TypedAggregate.reduce(
      TypedKeyValue.filterSlot(pairs, ColumnPick.Value, (value: Int) => value > 0),
      (left: Int, right: Int) => left + right,
    )
    lowered(filtered).shape shouldBe "HashAggregate(Exchange(FilterValue(Scan)))"
    val probe = DistCollection(joined).sumJoinLeft.plan
    val root = lowered(probe)
    root.shape shouldBe "JoinProbeSumLeft(Exchange(Scan), Exchange(Scan))"
  }

  it should "admit a slot stack above mapIntKey and leave the filter plan empty" in {
    val mapped = TypedKeyValue.mapIntKey(pairs, (key: Int) => key + 1)
    val once = TypedKeyValue.filterSlot(mapped, ColumnPick.Key, (key: Int) => key > 0)
    val twice = TypedKeyValue.filterSlot(once, ColumnPick.Key, (key: Int) => key < 10)
    PhysicalPlanner.lower(twice).shouldBeEmpty
    val counted = lowered(TypedAggregate.count(twice))
    counted.shape shouldBe "CountByKey(Exchange(FilterKey(FilterKey(MapKey(Scan)))))"
    val reduced = lowered(
      TypedAggregate.reduce(twice, (left: Int, right: Int) => left + right),
    )
    reduced.shape shouldBe "HashAggregate(Exchange(FilterKey(FilterKey(MapKey(Scan)))))"
    reduced match
      case PhysicalOp.Agg(_, AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntHash), _) =>
        succeed
      case other => fail(s"expected an int hash aggregate, got $other")
    val summed = lowered(TypedAggregate.plan[(Int, Int, Long)](twice, AggKind.CountSumInt))
    summed.shape shouldBe "CountSum(Exchange(FilterKey(FilterKey(MapKey(Scan)))))"
  }

  "countSumByKey" should "keep today's int root" in {
    val plan = TypedAggregate.plan[(Int, Int, Long)](pairs, AggKind.CountSumInt)
    val root = lowered(plan)
    root.shape shouldBe "CountSum(Exchange(Scan))"
  }

  it should "keep long and string counts" in {
    lowered(
      TypedAggregate.count(longPairs),
    ).shape shouldBe "CountByKey(Exchange(Scan))"
    lowered(
      TypedAggregate.count(stringPairs),
    ).shape shouldBe "CountByKey(Exchange(Scan))"
    lowered(
      TypedAggregate.reduce(longPairs, (left: Long, right: Long) => left + right),
    ).shape shouldBe "LongHashAggregate(Exchange(Scan))"
    lowered(
      TypedAggregate.reduce(stringPairs, (left: Int, right: Int) => left + right),
    ).shape shouldBe "StringHashAggregate(Exchange(Scan))"
  }

  private def lowered(plan: Plan[_]): PhysicalOp =
    PhysicalPlanner.lower(plan).getOrElse(fail(s"expected a root for $plan"))
