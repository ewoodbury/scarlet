package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan, TypedJoin}
import com.ewoodbury.scarlet.execution.schema.{ColumnType, KernelChoice}

/**
 * The join class is the key [[ColumnType]] on the two children, plus the strategy hint.
 *
 * [[PlanJoin.choose]] with key [[ColumnType.Int64]] and [[PhysicalOp.Kind.Pairs]] is the long
 * class. A choice that reads [[PhysicalOp.Kind]] alone returns the int class. A real long-pair
 * join still lowers to [[PhysicalOp.LongHashJoin]]. A real int-pair join still lowers to
 * [[PhysicalOp.HashJoin]]. An outer child and a null source [[ScanLowering]] refuses stay
 * [[scala.None]]. No new outer or null shape is accepted. [[PlanInfo.tag]] is not the check.
 */
class TestJoinClass extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = EngineConfig.get

  private val ints: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 1)

  private val longs: Dataset[(Long, Long)] =
    DatasetPlans.ofLongPairs(Array(1L, 2L), Array(10L, 20L), 1)

  private val strings: Plan[(String, Int)] =
    Plan.Source(Seq(Partition(Seq("b" -> 2, "a" -> 1))))

  private val doubles: Plan[(Double, Int)] =
    Plan.Source(Seq(Partition(Seq((1.0, 1)))))

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(originalConf.copy(columnarExecution = true))

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    super.afterEach()

  "JoinClass" should "read an Int64 key as the long class when the kind is pairs" in {
    val chosen = PlanJoin.choose(
      ColumnType.Int64,
      ColumnType.Int64,
      PhysicalOp.Kind.Pairs,
      None,
      PlanJoin.Place.Inner,
    )
    chosen shouldBe Some(KernelChoice.LongHashJoin)
    val child = PhysicalOp.Scan(PhysicalOp.Kind.Pairs, Seq.empty[Partition[?]])
    built(chosen, child) shouldBe "LongHashJoin"
  }

  it should "keep the strategy hint inside the key family" in {
    PlanJoin.choose(
      ColumnType.Int64,
      ColumnType.Int64,
      PhysicalOp.Kind.Pairs,
      Some(Plan.JoinStrategy.Broadcast),
      PlanJoin.Place.Inner,
    ) shouldBe Some(KernelChoice.LongBroadcastJoin)
    PlanJoin.choose(
      ColumnType.Int64,
      ColumnType.Int64,
      PhysicalOp.Kind.Pairs,
      Some(Plan.JoinStrategy.SortMerge),
      PlanJoin.Place.Left,
    ) shouldBe Some(KernelChoice.LongSortMergeLeftOuter)
    PlanJoin.choose(
      ColumnType.Int64,
      ColumnType.Int64,
      PhysicalOp.Kind.Pairs,
      Some(Plan.JoinStrategy.ShuffleHash),
      PlanJoin.Place.Inner,
    ) shouldBe Some(KernelChoice.LongHashJoin)
  }

  it should "read an Int32 key as the int class and a string key as the string class" in {
    PlanJoin.choose(
      ColumnType.Int32,
      ColumnType.Int32,
      PhysicalOp.Kind.LongPairs,
      None,
      PlanJoin.Place.Inner,
    ) shouldBe Some(KernelChoice.HashJoin)
    PlanJoin.choose(
      ColumnType.Utf8Dict,
      ColumnType.Utf8Dict,
      PhysicalOp.Kind.Pairs,
      None,
      PlanJoin.Place.Inner,
    ) shouldBe Some(KernelChoice.StringHashJoin)
  }

  it should "refuse disagreeing keys, a non-pair kind, and a key with no join class" in {
    PlanJoin.choose(
      ColumnType.Int32,
      ColumnType.Int64,
      PhysicalOp.Kind.Pairs,
      None,
      PlanJoin.Place.Inner,
    ) shouldBe Option.empty[KernelChoice]
    PlanJoin.choose(
      ColumnType.Int64,
      ColumnType.Int64,
      PhysicalOp.Kind.LongOuter,
      None,
      PlanJoin.Place.Inner,
    ) shouldBe Option.empty[KernelChoice]
    PlanJoin.choose(
      ColumnType.Int32,
      ColumnType.Int32,
      PhysicalOp.Kind.Triples,
      None,
      PlanJoin.Place.Inner,
    ) shouldBe Option.empty[KernelChoice]
    PlanJoin.choose(
      ColumnType.Float64,
      ColumnType.Float64,
      PhysicalOp.Kind.Pairs,
      None,
      PlanJoin.Place.Inner,
    ) shouldBe Option.empty[KernelChoice]
  }

  "a real join" should "lower int pairs to the int class and long pairs to the long class" in {
    shape(ints.join(ints).plan, "BroadcastJoin(Scan, Scan)")
    shape(longs.join(longs).plan, "LongBroadcastJoin(Scan, Scan)")
    shape(ints.shuffleHashJoin(ints).plan, "HashJoin(Exchange(Scan), Exchange(Scan))")
    shape(longs.shuffleHashJoin(longs).plan, "LongHashJoin(Exchange(Scan), Exchange(Scan))")
    shape(
      TypedJoin.inner(strings, strings, TypedJoin.hint(None)),
      "StringHashJoin(Exchange(Scan), Exchange(Scan))",
    )
    shape(longs.broadcastJoin(longs).plan, "LongBroadcastJoin(Scan, Scan)")
    shape(ints.sortMergeJoin(ints).plan, "SortMergeJoin(Exchange(Scan), Exchange(Scan))")
  }

  it should "keep the existing outer classes" in {
    shape(ints.leftOuterJoin(ints).plan, "HashLeftOuter(Exchange(Scan), Exchange(Scan))")
    shape(longs.leftOuterJoin(longs).plan, "LongHashLeftOuter(Exchange(Scan), Exchange(Scan))")
    shape(
      TypedJoin.leftOuter(strings, strings, TypedJoin.hint(None)),
      "StringHashLeftOuter(Exchange(Scan), Exchange(Scan))",
    )
    shape(
      TypedJoin.leftOuter(ints.plan, ints.plan, TypedJoin.hint(Some(Plan.JoinStrategy.Broadcast))),
      "BroadcastLeftOuter(Scan, Scan)",
    )
  }

  it should "leave an outer child and a null or double key refused" in {
    val outer = ints.leftOuterJoin(ints).plan
    PhysicalPlanner.lower(TypedJoin.inner(outer, outer, TypedJoin.hint(None))) shouldBe Option
      .empty[PhysicalOp]
    PhysicalPlanner.lower(TypedJoin.leftOuter(outer, outer, TypedJoin.hint(None))) shouldBe
      Option.empty[PhysicalOp]
    val refused = Plan.Source(Seq(Partition(Seq(nullPair))))
    PhysicalPlanner.lower(TypedJoin.inner(refused, ints.plan, TypedJoin.hint(None))) shouldBe
      Option.empty[PhysicalOp]
    PhysicalPlanner.lower(TypedJoin.leftOuter(refused, ints.plan, TypedJoin.hint(None))) shouldBe
      Option.empty[PhysicalOp]
    PhysicalPlanner.lower(TypedJoin.inner(doubles, doubles, TypedJoin.hint(None))) shouldBe Option
      .empty[PhysicalOp]
    PhysicalPlanner.lower(TypedJoin.leftOuter(doubles, doubles, TypedJoin.hint(None))) shouldBe
      Option.empty[PhysicalOp]
  }

  private def shape(plan: Plan[?], expected: String): Unit =
    val lowered = PhysicalPlanner.lower(plan).getOrElse(fail(s"$expected did not lower"))
    lowered.shape shouldBe expected

  private def built(choice: Option[KernelChoice], child: PhysicalOp): String =
    val op = choice
      .flatMap(tag => PlanJoin.build(tag, child, child, None))
      .getOrElse(fail(s"no node for $choice"))
    op match
      case PhysicalOp.TypedJoin(_, _, choice, _, _) => choice.tag
      case other => fail(s"expected a hash join class, got $other")

  /**
   * Named erasure boundary. `Tuple2` keeps a null `Integer`. `(Int, Int)` would unbox it, so the
   * source would not be the null key [[ScanLowering]] refuses.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullPair: (Int, Int) =
    Tuple2(null, Int.box(1)).asInstanceOf[(Int, Int)]
