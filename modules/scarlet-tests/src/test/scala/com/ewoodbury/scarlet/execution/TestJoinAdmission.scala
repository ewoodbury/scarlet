package com.ewoodbury.scarlet.execution
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{LogicalType, Selection}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan}
import com.ewoodbury.scarlet.execution.PlanInfo.{
  Bound,
  NullAdmission,
  Operator,
  ReducerWitness,
  Side,
}
import com.ewoodbury.scarlet.execution.schema.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Joins feed [[PlanInfo]].
 *
 * A hash, broadcast, or sort-merge join reports three columns on its [[Bound]]. `countByKey` of
 * that join is [[KernelChoice.CountThroughProbe]] and matches the row checksum. `reduceByKey` that
 * adds longs reads the project above the join and is [[KernelChoice.IntLongProjectSum]]. Any other
 * reducer on that project does not lower. An outer join and a source [[ScanLowering]] would refuse
 * are [[scala.None]] from the null policy. `sumJoinLeft` lowers onto the wide join and group
 * operators the SQL path runs.
 */
class TestJoinAdmission
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport
    with ConfLifecycle:

  private val saved = originalConf

  override def beforeEach(): Unit =
    EngineConfig.set(saved.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()

  "a hash, broadcast, or sort-merge join" should "report three columns on its Bound" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 3), Array(100, 300))
    val hash = boundOf(left.shuffleHashJoin(right).plan)
    val broadcast = boundOf(left.broadcastJoin(right).plan)
    val merged = boundOf(left.sortMergeJoin(right).plan)
    threeInts(hash, KernelChoice.HashJoin)
    threeInts(broadcast, KernelChoice.BroadcastJoin)
    threeInts(merged, KernelChoice.SortMergeJoin)
    val joinOp = hash.op
    KindTable.schemaOf(joinOp) shouldBe Vector(
      LogicalType.Int32,
      LogicalType.Int32,
      LogicalType.Int32,
    )
    KindTable.isIntLong(KindTable.schemaOf(joinOp)) shouldBe false
    KindTable.isIntLongAggregate(joinOp) shouldBe false
  }

  "countByKey over a join" should "count through the probe and match the row checksum" in {
    val left = pairs(Array(1, 2, 1), Array(10, 20, 30))
    val right = pairs(Array(1, 2, 3), Array(100, 200, 300))
    List(
      left.join(right),
      left.broadcastJoin(right),
      left.sortMergeJoin(right),
    ).foreach { joined =>
      val counted = joined.countByKey
      val root = published(counted.plan)
      root match
        case PhysicalOp.Agg(
              PhysicalOp.TypedJoin(_, _, KernelChoice.HashJoin, _, _),
              AggForm.CountByKey,
              _,
            ) =>
          succeed
        case other => fail(s"expected count-through-probe, got ${other.shape}")
      root.shape should include("CountByKey(HashJoin(")
      root.shape should not include "Project"
      val columnar = counted.collect().toMap
      columnar shouldBe row(counted.collect().toMap)
      val checksum = CrossEngineShapes.pairChecksum(columnar)
      println(s"countByKey ${root.shape} checksum $checksum")
      checksum shouldBe CrossEngineShapes.pairChecksum(row(counted.collect()))
    }
  }

  "reduceByKey over a projected join" should "sum longs only when the reducer adds them" in {
    val left = pairs(Array(1, 2, 1), Array(10, 20, 30))
    val right = pairs(Array(1, 2, 3), Array(100, 200, 300))
    val joined = left.join(right)
    val projected = joined.map { case (key, pair) => (key, pair._1.toLong) }
    KindTable.known(lowered(projected.plan)) shouldBe KindTable.AssumedIntLong
    val summed = projected.reduceByKey((leftSum: Long, rightSum: Long) => leftSum + rightSum)
    val root = published(summed.plan)
    root match
      case PhysicalOp.Agg(_, AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum), _) =>
        succeed
      case other => fail(s"expected an int-long sum aggregate, got ${other.shape}")
    root.shape shouldBe
      "HashAggregate(Exchange(Project(HashJoin(Exchange(Scan), Exchange(Scan)))))"
    val columnar = summed.collect().toMap
    columnar shouldBe row(summed.collect().toMap)
    val checksum = CrossEngineShapes.sumChecksum(columnar)
    println(s"reduceByKey over join checksum $checksum")
    checksum shouldBe CrossEngineShapes.sumChecksum(row(summed.collect()))
    val longest =
      projected.reduceByKey((leftSum: Long, rightSum: Long) => math.max(leftSum, rightSum))
    PhysicalPlanner.lower(longest.plan).shouldBeEmpty
    longest.collect().toMap shouldBe row(longest.collect().toMap)
    val nested = joined
      .map { case (key, pair) => (key, pair) }
      .reduceByKey((leftPair: (Int, Int), rightPair: (Int, Int)) =>
        (leftPair._1 + rightPair._1, leftPair._2 + rightPair._2),
      )
    PhysicalPlanner.lower(nested.plan).shouldBeEmpty
    nested.collect().toMap shouldBe row(nested.collect().toMap)
  }

  "reduceByKey of the join node" should "not pretend the join is an int-long source" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(100, 200))
    val joined = left.join(right).plan
    val child = lowered(joined)
    PlanAggregate
      .choiceFor(
        child,
        Operator.ReduceByKey,
        ReducerWitness.AddsLongs,
      )
      .shouldBeEmpty
    PlanAggregate.choiceFor(
      child,
      Operator.CountByKey,
      ReducerWitness.NotApplicable,
    ) shouldBe Some(KernelChoice.CountThroughProbe)
  }

  "an outer join" should "be None from the Absence policy on the Bound" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1), Array(100))
    val outer = left.leftOuterJoin(right)
    val bound = boundOf(outer.plan)
    PlanInfo.Bound.nulls(bound) shouldBe NullAdmission.Policy(NullPolicy.Absence)
    PlanInfo.Bound.side(bound) shouldBe Side.Outer
    val columns = bound.output match
      case Output.Columns(found) => found
      case Output.IntLongPairs(_) => fail("int-long map values are not join columns")
      case Output.Opaque(reason) => fail(reason)
    columns.exists(absent) shouldBe true
    PhysicalPlanner.lower(outer.countByKey.plan).shouldBeEmpty
    PlanAggregate
      .choiceFor(
        bound.op,
        Operator.CountByKey,
        ReducerWitness.NotApplicable,
      )
      .shouldBeEmpty
  }

  "a source ScanLowering refuses" should "not count through a join" in {
    val refused = DatasetPlans(Plan.Source(Seq(Partition(Seq(nullPair)))))
    val right = pairs(Array(1), Array(10))
    PhysicalPlanner.lower(refused.plan).shouldBeEmpty
    PhysicalPlanner.lower(refused.join(right).plan).shouldBeEmpty
    PhysicalPlanner.lower(refused.join(right).countByKey.plan).shouldBeEmpty
  }

  "sumJoinLeft" should "lower onto the wide join and group operators" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(100, 200))
    val summed = left.join(right).sumJoinLeft
    val root = published(summed.plan)
    root.shape shouldBe
      "WideCompute(WideHashJoin(WideGroupList(Scan),WideGroupList(WideProject(Scan))))"
    summed.collect().toMap shouldBe row(summed.collect().toMap)
  }

  private def absent(column: ColumnLayout): Boolean = column.nullPolicy match
    case NullPolicy.Absence => true
    case NullPolicy.Present | NullPolicy.Nullable => false

  private def pairs(keys: Array[Int], values: Array[Int]): Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(keys, values, 2)

  private def boundOf(plan: Plan[?]): Bound =
    PlanInfo.Bound.of(lowered(plan), Vector.empty, ReducerWitness.NotApplicable)

  private def lowered(plan: Plan[?]): PhysicalOp =
    PhysicalPlanner.lower(plan).getOrElse(fail(s"expected a root for $plan"))

  private def threeInts(bound: Bound, kernel: KernelChoice): Unit =
    bound.kernel shouldBe kernel
    bound.selection shouldBe Vector.empty[Selection.Step]
    bound.reducer shouldBe ReducerWitness.NotApplicable
    bound.output match
      case Output.Columns(Vector(key, left, right)) =>
        key.columnType shouldBe ColumnType.Int32
        left.columnType shouldBe ColumnType.Int32
        right.columnType shouldBe ColumnType.Int32
        key.nullPolicy shouldBe NullPolicy.Nullable
        left.nullPolicy shouldBe NullPolicy.Nullable
        right.nullPolicy shouldBe NullPolicy.Nullable
      case other => fail(s"join bound was $other")
    bound.output should not be KindTable.AssumedIntLong

  /**
   * The lowered root and a published batch. A row checksum still matches after
   * [[ColumnarFallback]].
   */
  private def published(plan: Plan[?]): PhysicalOp =
    val root = lowered(plan)
    TypedActs.tryRun(plan).isDefined shouldBe true
    root

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullPair: (Int, Int) =
    Tuple2(null, Int.box(1)).asInstanceOf[(Int, Int)]
