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
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * The joinagg bridge rewrite (B10 row 4): the typed join-then-sum as the wide `JoinedGroup` form.
 *
 * The rewrite is a pure plan function behind `ScarletConf.joinAggBridge`, off by default. These
 * tests pin the rewritten tree before and after `Optimize.simplify`, every guard's `None`, the
 * semantics against a per-key oracle, and that lowering still produces `JoinProbeSum` with the
 * flag at its default. With the flag on, the lowering bridge runs the rewritten tree: these tests
 * pin the marker op, the side plans it carries, the null-freedom witness on a hand-built `Pairs`
 * source, and the flag-on results and counts against the flag-off ones.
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
    JoinAggBridge.rewrite(left.shuffleHashJoin(right).sumJoinLeft.plan).shouldBeEmpty
    JoinAggBridge.rewrite(left.sortMergeJoin(right).sumJoinLeft.plan).shouldBeEmpty
    JoinAggBridge.rewrite(left.broadcastJoin(right).sumJoinLeft.plan).shouldBeEmpty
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
    JoinAggBridge.rewrite(aggregate).shouldBeEmpty
  }

  it should "return None for a null-capable side" in {
    val present = boxedPairs(Seq(cell(1, 4), cell(2, 5)))
    val nullKey = boxedPairs(Seq(cell(1, 4), cell(null, 9)))
    val nullValue = boxedPairs(Seq(cell(1, 4), cell(2, null)))
    val right = pairs(Array(1, 2), Array(3, 4))
    JoinAggBridge.rewrite(nullKey.join(right).sumJoinLeft.plan).shouldBeEmpty
    JoinAggBridge.rewrite(present.join(nullKey).sumJoinLeft.plan).shouldBeEmpty
    JoinAggBridge.rewrite(nullValue.join(right).sumJoinLeft.plan).shouldBeEmpty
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
    JoinAggBridge.rewrite(other).shouldBeEmpty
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
    JoinAggBridge.rewrite(aggregate).shouldBeEmpty
  }

  it should "return None for long or string pairs" in {
    val right = pairs(Array(1), Array(3))
    val longSides = boxedPairs(Seq((1L, 4L), (2L, 5L)))
    val stringSides = boxedPairs(Seq(("a", 4), ("b", 5)))
    // A LongPairs descriptor is not int pairs; unknown sources are checked row by row.
    JoinAggBridge.rewrite(longSides.join(right).sumJoinLeft.plan).shouldBeEmpty
    JoinAggBridge.rewrite(stringSides.join(right).sumJoinLeft.plan).shouldBeEmpty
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

  // --- flag on: the bridge runs ----------------------------------------------------------

  it should "run both sum joins through the bridge and match the oracle" in {
    val leftRows = Seq((7, 100), (7, -100), (7, 5), (7, 6), (1, 10), (1, 20), (2, 30), (3, -5))
    val rightRows = Seq(
      (7, 1),
      (7, 2),
      (7, 3),
      (7, -1),
      (7, 0),
      (1, 3),
      (2, 4),
      (2, -4),
      (9, 8),
    )
    val left = pairsFrom(leftRows)
    val right = pairsFrom(rightRows)
    val offLeft = left.join(right).sumJoinLeft.collect().toMap
    val offRight = left.join(right).sumJoinRight.collect().toMap
    val offLeftCount = left.join(right).sumJoinLeft.count()
    val offRightCount = left.join(right).sumJoinRight.count()
    withBridgeOn {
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
      left.join(right).sumJoinLeft.collect().toMap shouldBe offLeft
      left.join(right).sumJoinRight.collect().toMap shouldBe offRight
      left.join(right).sumJoinLeft.count() shouldBe offLeftCount
      left.join(right).sumJoinRight.count() shouldBe offRightCount
      offLeftCount shouldBe oracle(leftRows, rightRows, measureLeft = true).size.toLong
    }
  }

  it should "run an empty side through the bridge and return no groups" in {
    val left = pairsFrom(Seq((1, 5), (2, 6)))
    val right = pairsFrom(Seq.empty[(Int, Int)])
    withBridgeOn {
      left.join(right).sumJoinLeft.collect() shouldBe empty
      left.join(right).sumJoinRight.collect() shouldBe empty
      left.join(right).sumJoinLeft.count() shouldBe 0L
    }
  }

  it should "run the filtered CrossEngineShapes.joinAgg sides through the bridge" in {
    val keys = (0 until 64).map(index => index % 16).toArray
    val left = pairs(keys, (0 until 64).map(index => index * 2).toArray)
    val right = pairs(keys, (0 until 64).map(index => 60 - index).toArray)
    for filters <- Seq(1, 2) do
      val off = CrossEngineShapes.joinAgg(left, right, filters).collect().toMap
      val offCount = CrossEngineShapes.joinAgg(left, right, filters).count()
      withBridgeOn {
        CrossEngineShapes.joinAgg(left, right, filters).collect().toMap shouldBe off
        CrossEngineShapes.joinAgg(left, right, filters).count() shouldBe offCount
      }
    // A filter on one side only.
    val keyedLeft = left.filterKeys((key: Int) => key % 3 != 0)
    val offOne = keyedLeft.join(right).sumJoinLeft.collect().toMap
    withBridgeOn {
      keyedLeft.join(right).sumJoinLeft.collect().toMap shouldBe offOne
      keyedLeft.join(right).sumJoinLeft.count() shouldBe offOne.size.toLong
    }
  }

  it should "keep a null-capable side on today's route with the flag on" in {
    val right = pairs(Array(1, 2), Array(3, 4))
    val nullKey = boxedPairs(Seq(cell(1, 4), cell(null, 9)))
    val nullValue = boxedPairs(Seq(cell(1, 4), cell(2, null)))
    val present = boxedPairs(Seq(cell(1, 4), cell(2, 5)))
    val colls = Seq(
      nullKey.join(right).sumJoinLeft,
      nullValue.join(right).sumJoinLeft,
      present.join(nullValue).sumJoinRight,
    )
    for coll <- colls do
      val off = coll.collect().toMap
      withBridgeOn {
        PhysicalPlanner
          .lower(coll.plan)
          .map(_.shape)
          .exists(_.startsWith("JoinProbeSum")) shouldBe true
        coll.collect().toMap shouldBe off
      }
  }

  it should "decline a hand-built Pairs source with a null and run an all-present one" in {
    val right = pairs(Array(1, 2), Array(3, 4))
    val nullKey = pairsDeclared(Seq(cell(1, 4), cell(null, 9)))
    val nullValue = pairsDeclared(Seq(cell(1, 4), cell(2, null)))
    val present = pairsDeclared(Seq(cell(1, 4), cell(2, 5)))
    JoinAggBridge.rewrite(nullKey.join(right).sumJoinLeft.plan).shouldBeEmpty
    JoinAggBridge.rewrite(nullValue.join(right).sumJoinLeft.plan).shouldBeEmpty
    JoinAggBridge.rewrite(present.join(right).sumJoinLeft.plan).isDefined shouldBe true
    val offNullKey = nullKey.join(right).sumJoinLeft.collect().toMap
    val offNullValue = nullValue.join(right).sumJoinLeft.collect().toMap
    withBridgeOn {
      nullKey.join(right).sumJoinLeft.collect().toMap shouldBe offNullKey
      nullValue.join(right).sumJoinLeft.collect().toMap shouldBe offNullValue
      PhysicalPlanner
        .lower(present.join(right).sumJoinLeft.plan)
        .map(_.shape)
        .exists(_.startsWith("JoinAggBridge")) shouldBe true
      present.join(right).sumJoinLeft.collect().toMap shouldBe oracle(
        Seq((1, 4), (2, 5)),
        Seq((1, 3), (2, 4)),
        measureLeft = true,
      )
    }
  }

  it should "keep hinted shapes on JoinProbeSum with the flag on" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(3, 4))
    val colls = Seq(
      left.shuffleHashJoin(right).sumJoinLeft,
      left.sortMergeJoin(right).sumJoinLeft,
      left.broadcastJoin(right).sumJoinLeft,
    )
    for coll <- colls do
      val offShape = PhysicalPlanner.lower(coll.plan).map(_.shape)
      val off = coll.collect().toMap
      withBridgeOn {
        PhysicalPlanner.lower(coll.plan).map(_.shape) shouldBe offShape
        coll.collect().toMap shouldBe off
      }
  }

  it should "keep long, string, and other-reducer shapes on today's lowering with the flag on" in {
    val right = pairs(Array(1), Array(3))
    val longSides = boxedPairs(Seq((1L, 4L), (2L, 5L)))
    val stringSides = boxedPairs(Seq(("a", 4), ("b", 5)))
    val left = pairs(Array(1), Array(10))
    val mapOp = sumJoinMapOp(left.join(right).sumJoinLeft)
    val otherReducer = Plan.RelOp[(Int, Long)](
      Rel.Aggregate(
        Rel.ElemScan(),
        Vector.empty,
        Vector.empty,
        Some(AggKind.ReduceByKey((a: Long, b: Long) => a - b)),
      ),
      Vector(mapOp),
    )
    val shapes = Seq(
      longSides.join(right).sumJoinLeft.plan,
      stringSides.join(right).sumJoinLeft.plan,
      otherReducer,
    )
    for plan <- shapes do
      val offShape = PhysicalPlanner.lower(plan).map(_.shape)
      withBridgeOn {
        PhysicalPlanner.lower(plan).map(_.shape) shouldBe offShape
      }
  }

  it should "lower to the bridge marker carrying the simplified tree and the side plans" in {
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(3, 4))
    val coll = left.join(right).sumJoinLeft
    withBridgeOn {
      PhysicalPlanner.lower(coll.plan) match
        case Some(op @ PhysicalOp.JoinAggBridge(rel, sides)) =>
          op.shape shouldBe "JoinAggBridge"
          rel match
            case Rel.Project(
                  Rel.Join(_: Rel.Aggregate, _: Rel.Aggregate, _, _, _, false, _, _),
                  _,
                  None,
                ) =>
              ()
            case other => fail(s"the marker does not carry the JoinedGroup form: $other")
          sides shouldBe Vector(left.plan, right.plan)
        case other => fail(s"the flag-on lowering is not the bridge marker: $other")
      // The typed action completes on columns: a fallback to rows would be `None` here.
      Executor
        .act(coll.plan, QueryContext.compatibility, Executor.TypedAction.Collect[(Int, Long)]())
        .isDefined shouldBe true
      Executor
        .act(coll.plan, QueryContext.compatibility, Executor.TypedAction.Count)
        .isDefined shouldBe true
    }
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

  it should "leave every bridge shape on JoinProbeSum with the flag off" in {
    ScarletConf.get.joinAggBridge shouldBe false
    val left = pairs(Array(1, 2), Array(10, 20))
    val right = pairs(Array(1, 2), Array(3, 4))
    val present = boxedPairs(Seq(cell(1, 4), cell(2, 5)))
    val declared = pairsDeclared(Seq(cell(1, 4), cell(2, 5)))
    val colls = Seq(
      left.join(right).sumJoinLeft,
      left.join(right).sumJoinRight,
      left.filterKeys((key: Int) => key > 0).join(right).sumJoinLeft,
      CrossEngineShapes.joinAgg(left, right, 1),
      CrossEngineShapes.joinAgg(left, right, 2),
      left.shuffleHashJoin(right).sumJoinLeft,
      present.join(right).sumJoinLeft,
      declared.join(right).sumJoinLeft,
    )
    for coll <- colls do
      PhysicalPlanner
        .lower(coll.plan)
        .map(_.shape)
        .exists(_.startsWith("JoinProbeSum")) shouldBe true
  }

  // --- helpers -------------------------------------------------------------------------

  /** Runs `body` with the joinagg bridge flag on, then restores the current conf. */
  private def withBridgeOn(body: => Unit): Unit =
    val current = ScarletConf.get
    ScarletConf.set(current.copy(joinAggBridge = true))
    try body
    finally ScarletConf.set(current)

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

  /**
   * A hand-built source that claims the `Pairs` descriptor without owning the arrays. The cast
   * only reaches the typed DistCollection surface; the rows stay boxed `(Any, Any)` tuples.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def pairsDeclared(rows: Seq[(Any, Any)]): DistCollection[(Int, Int)] =
    DistCollection(
      Plan
        .Source(Seq(Partition(rows)), Plan.SourceDescriptor.Pairs)
        .asInstanceOf[Plan[(Int, Int)]],
    )
