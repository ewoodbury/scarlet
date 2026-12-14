package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{
  DistCollection,
  JoinAggBridge,
  JoinSumColumn,
  JoinSumProjection,
  LongSum,
}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * The joinagg bridge rewrite (B10 row 4): the typed join-then-sum as the wide `JoinedGroup` form.
 *
 * The rewrite is a pure plan function behind `ScarletConf.joinAggBridge`, off by default. These
 * tests pin the rewritten tree before and after `Optimize.simplify`, every guard's `None`, the
 * semantics against a per-key oracle, and that lowering still produces `JoinProbeSum` with the
 * flag at its default. The typed call is never executed through the rewrite; the lowering bridge
 * is a later change.
 */
class TestJoinAggBridge extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get
  private val partitions = 2

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = true,
        threadPoolSize = 2,
        defaultShufflePartitions = 4,
      ),
    )

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(originalConf)
    super.afterEach()

  // --- the rewritten shape -------------------------------------------------------------

  "the bridge" should "rewrite sumJoinLeft to the wide group and fire JoinedGroup" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(3, 4))
    val rewritten = JoinAggBridge.rewrite(left.join(right).sumJoinLeft.plan)
    rewritten.map(_._1) shouldBe Some(wideGroup(measured = 1))
    rewritten.map(_._2) shouldBe Some(Vector(left.plan, right.plan))
    joinedGroupForm(rewritten)
  }

  it should "rewrite sumJoinRight to the wide group and fire JoinedGroup" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(3, 4))
    val rewritten = JoinAggBridge.rewrite(left.join(right).sumJoinRight.plan)
    rewritten.map(_._1) shouldBe Some(wideGroup(measured = 2))
    joinedGroupForm(rewritten)
  }

  it should "rewrite the CrossEngineShapes.joinAgg shape with filtered sides" in {
    val left = pairs(Array(1, 2, 3, 4), Array(10, 20, 30, 40))
    val right = pairs(Array(1, 2, 3, 4), Array(5, 6, 7, 8))
    for filters <- Seq(1, 2) do
      val rewritten = JoinAggBridge.rewrite(CrossEngineShapes.joinAgg(left, right, filters).plan)
      // sumJoinLeft measures the left value, column 1 of the joined (lk, lv, rv).
      rewritten.map(_._1) shouldBe Some(wideGroup(measured = 1))
      joinedGroupForm(rewritten)
  }

  it should "keep a side's own filter in its side plan" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(3, 4))
    val filteredLeft = left.filterKeys((key: Int) => key > 0)
    val filteredRight = right.filterKeys((key: Int) => key > 0).filterValues((v: Int) => v < 50)
    val rewritten = JoinAggBridge.rewrite(filteredLeft.join(filteredRight).sumJoinLeft.plan)
    rewritten.map(_._2) shouldBe Some(Vector(filteredLeft.plan, filteredRight.plan))
  }

  // --- guards --------------------------------------------------------------------------

  it should "return None for each join hint" in {
    val left = pairs(Array(1), Array(10))
    val right = pairs(Array(1), Array(3))
    JoinAggBridge.rewrite(left.shuffleHashJoin(right).sumJoinLeft.plan) shouldBe None
    JoinAggBridge.rewrite(left.sortMergeJoin(right).sumJoinLeft.plan) shouldBe None
    JoinAggBridge.rewrite(left.broadcastJoin(right).sumJoinLeft.plan) shouldBe None
  }

  it should "return None for an outer join" in {
    val left = pairs(Array(1), Array(10))
    val right = pairs(Array(1), Array(3))
    // The typed API cannot build an outer-join sumJoin (the row type carries Option), so the
    // shape is assembled by hand with a Left place. The guard reads only the place, never the
    // projection, so the witness is inert here.
    val outerJoin = TypedJoin.plan[(Int, (Int, Int))](left.plan, right.plan, JoinPlace.Left, None)
    val projection = new JoinSumProjection[(Int, (Int, Int))](
      JoinSumColumn.Left,
      summon[(Int, (Int, Int)) =:= (Int, (Int, Int))],
    )
    val aggregate = Plan.RelOp[(Int, Long)](
      Rel
        .Aggregate(Rel.ElemScan(), Vector.empty, Vector.empty, Some(AggKind.ReduceByKey(LongSum))),
      Vector(Plan.MapOp(outerJoin, projection)),
    )
    JoinAggBridge.rewrite(aggregate) shouldBe None
  }

  it should "return None for a null-capable side" in {
    val present = boxedPairs(Seq(cell(1, 4), cell(2, 5)))
    val nullKey = boxedPairs(Seq(cell(1, 4), cell(null, 9)))
    val nullValue = boxedPairs(Seq(cell(1, 4), cell(2, null)))
    val right = pairs(Array(1, 2), Array(3, 4))
    JoinAggBridge.rewrite(nullKey.join(right).sumJoinLeft.plan) shouldBe None
    JoinAggBridge.rewrite(present.join(nullKey).sumJoinLeft.plan) shouldBe None
    JoinAggBridge.rewrite(nullValue.join(right).sumJoinLeft.plan) shouldBe None
    // An all-present boxed source still rewrites.
    rewrittenIs(present.join(right).sumJoinLeft.plan, wideGroup(measured = 1))
  }

  it should "return None for a different reducer" in {
    val left = pairs(Array(1), Array(10))
    val right = pairs(Array(1), Array(3))
    val mapOp = sumJoinMapOp(left.join(right).sumJoinLeft)
    val other = Plan.RelOp[(Int, Long)](
      Rel.Aggregate(
        Rel.ElemScan(),
        Vector.empty,
        Vector.empty,
        Some(AggKind.ReduceByKey((a: Long, b: Long) => a - b)),
      ),
      Vector(mapOp),
    )
    JoinAggBridge.rewrite(other) shouldBe None
  }

  it should "return None for a generic map instead of JoinSumProjection" in {
    val left = pairs(Array(1), Array(10))
    val right = pairs(Array(1), Array(3))
    val generic = Plan.MapOp(
      left.join(right).plan,
      (row: (Int, (Int, Int))) => (row._1, row._2._1.toLong),
    )
    val aggregate = Plan.RelOp[(Int, Long)](
      Rel
        .Aggregate(Rel.ElemScan(), Vector.empty, Vector.empty, Some(AggKind.ReduceByKey(LongSum))),
      Vector(generic),
    )
    JoinAggBridge.rewrite(aggregate) shouldBe None
  }

  it should "return None for long or string pairs" in {
    val right = pairs(Array(1), Array(3))
    val longSides = boxedPairs(Seq((1L, 4L), (2L, 5L)))
    val stringSides = boxedPairs(Seq(("a", 4), ("b", 5)))
    // A LongPairs descriptor is not int pairs; unknown sources are checked row by row.
    JoinAggBridge.rewrite(longSides.join(right).sumJoinLeft.plan) shouldBe None
    JoinAggBridge.rewrite(stringSides.join(right).sumJoinLeft.plan) shouldBe None
  }

  // --- equivalence ---------------------------------------------------------------------

  it should "match the per-key oracle for both columns" in {
    val leftRows = Seq((1, 10), (1, 20), (2, 30), (3, -5))
    val rightRows = Seq((1, 3), (2, 4), (2, -4))
    val left = pairsFrom(leftRows)
    val right = pairsFrom(rightRows)
    left.join(right).sumJoinLeft.collect().toMap shouldBe oracle(
      leftRows,
      rightRows,
      measureLeft = true,
    )
    left.join(right).sumJoinRight.collect().toMap shouldBe oracle(
      leftRows,
      rightRows,
      measureLeft = false,
    )
  }

  it should "match the oracle with duplicate keys and a key missing on one side" in {
    val leftRows = Seq((1, 5), (1, 7), (2, 1), (9, 100))
    val rightRows = Seq((1, 2), (1, 3), (2, 4))
    val left = pairsFrom(leftRows)
    val right = pairsFrom(rightRows)
    left.join(right).sumJoinLeft.collect().toMap shouldBe oracle(
      leftRows,
      rightRows,
      measureLeft = true,
    )
    left.join(right).sumJoinRight.collect().toMap shouldBe oracle(
      leftRows,
      rightRows,
      measureLeft = false,
    )
  }

  it should "match the oracle with an empty side" in {
    val leftRows = Seq((1, 5), (2, 6))
    val rightRows = Seq.empty[(Int, Int)]
    val left = pairsFrom(leftRows)
    val right = pairsFrom(rightRows)
    left.join(right).sumJoinLeft.collect() shouldBe empty
    left.join(right).sumJoinLeft.collect().toMap shouldBe oracle(
      leftRows,
      rightRows,
      measureLeft = true,
    )
  }

  // --- lowering is untouched -----------------------------------------------------------

  it should "leave lowering on JoinProbeSum with the flag at its default" in {
    ScarletConf.get.joinAggBridge shouldBe false
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(3, 4))
    PhysicalPlanner
      .lower(left.join(right).sumJoinLeft.plan)
      .map(_.shape)
      .exists(_.startsWith("JoinProbeSumLeft")) shouldBe true
    PhysicalPlanner
      .lower(left.join(right).sumJoinRight.plan)
      .map(_.shape)
      .exists(_.startsWith("JoinProbeSumRight")) shouldBe true
    PhysicalPlanner.lower(CrossEngineShapes.joinAgg(left, right, 2).plan).isDefined shouldBe true
  }

  // --- helpers -------------------------------------------------------------------------

  /**
   * The wide tree the bridge must produce: a group by the join key summing the measured column.
   */
  private def wideGroup(measured: Int): Rel =
    Rel.Aggregate(
      Rel.Join(leaf, leaf, JoinKey(0), JoinKey(0), None, outer = false, JoinPlace.Wide, None),
      Vector(0),
      Vector(Measure.Sum(measured)),
      None,
    )

  private val leaf: Rel =
    Rel.Scan(
      Schema(Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int32))),
      None,
    )

  private def rewrittenIs(plan: Plan[?], expected: Rel): Unit =
    JoinAggBridge.rewrite(plan).map(_._1) shouldBe Some(expected)

  /** After `Optimize.simplify` the tree is a project of a join of two per-side aggregates. */
  private def joinedGroupForm(rewritten: Option[(Rel, Vector[Plan[?]])]): Unit =
    rewritten.foreach { (rel, _) =>
      Optimize.simplify(rel) match
        case Rel.Project(
              Rel.Join(Rel.Aggregate(_, _, _, _), Rel.Aggregate(_, _, _, _), _, _, _, _, _, _),
              _,
              None,
            ) =>
          ()
        case other => fail(s"JoinedGroup did not fire: $other")
    }

  /** Per key present on both sides, the measured side's sum times the other side's match count. */
  private def oracle(
      leftRows: Seq[(Int, Int)],
      rightRows: Seq[(Int, Int)],
      measureLeft: Boolean,
  ): Map[Int, Long] =
    val leftByKey = leftRows.groupBy(_._1)
    val rightByKey = rightRows.groupBy(_._1)
    (leftByKey.keySet intersect rightByKey.keySet).map { key =>
      val leftSum = leftByKey(key).foldLeft(0L)((acc, row) => acc + row._2.toLong)
      val rightSum = rightByKey(key).foldLeft(0L)((acc, row) => acc + row._2.toLong)
      val leftCount = leftByKey(key).size.toLong
      val rightCount = rightByKey(key).size.toLong
      key -> (if measureLeft then leftSum * rightCount else rightSum * leftCount)
    }.toMap

  private def sumJoinMapOp(coll: DistCollection[(Int, Long)]): Plan[?] = coll.plan match
    case Plan.RelOp(_, Vector(mapOp)) => mapOp
    case _ => throw new AssertionError("expected a sumJoin plan")

  private def pairs(keys: Array[Int], values: Array[Int]): DistCollection[(Int, Int)] =
    DistCollection.ofIntPairs(keys, values, partitions)

  private def pairsFrom(rows: Seq[(Int, Int)]): DistCollection[(Int, Int)] =
    DistCollection.ofIntPairs(rows.map(_._1).toArray, rows.map(_._2).toArray, partitions)

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def cell(key: Any, value: Any): (Any, Any) = (key, value)

  // The source stores the boxed rows as given; the cast only reaches the typed DistCollection
  // surface. The bridge guard and the executor read the cells as Any, never as (Int, Int).
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def boxedPairs(rows: Seq[(Any, Any)]): DistCollection[(Int, Int)] =
    DistCollection(Plan.Source(Seq(Partition(rows))).asInstanceOf[Plan[(Int, Int)]])
