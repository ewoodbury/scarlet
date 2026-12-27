package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.WideGroup
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Route pins for a typed `countByKey` over int pair columns: the count lowers to the same physical
 * operator and kernel the equivalent SQL grouped count uses. The typed plan stores the call as the
 * kindless group SQL writes for `count(*)` — the key column as the group key and the classic
 * `Sum`/`Min`/`Max` bundle over it as the measure — which lowers to a `WideGroup` over the pair
 * stack. At the sizes below, both arms take the fused group fold: the typed stack compiles into
 * pair steps over the two columns and [[RunColumns.foldPairGroup]] folds every stripe into the
 * kernel's own [[WideGroup.Keys]] table, and the SQL arm enters the same fold through the staged
 * aggregate's fused twin. The three shapes are the `EngineParityBench` count-by-key shapes.
 */
class TestCountByGroupRoute
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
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
    WideGroup.resetAggregateCallsForTest()
    WideGroup.resetEmitsForTest()
    RunColumns.resetFoldedGroupsForTest()

  // Above the fused fold's row threshold, so both arms take the fused path.
  private val rows = 40000
  private val keys = Array.tabulate(rows)(row => row % 200)
  private val values = Array.tabulate(rows)(row => if (row % 7 == 0) then -row else row)

  private def ints: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(keys, values, 4)

  private def filtered: Dataset[(Int, Int)] =
    ints
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.ints("v", values)),
      4,
    )

  "typed countByKey" should "store the count as the SQL count(*) group" in {
    val counted = ints.countByKey
    counted.plan match
      case Plan.RelOp(Rel.Aggregate(Rel.ElemScan(_), groupKeys, measures, kind), Vector(_)) =>
        groupKeys shouldBe Vector(0)
        measures shouldBe Vector(Measure.Sum(0), Measure.Min(0), Measure.Max(0))
        kind shouldBe Option.empty[AggKind]
        // The kindless node is one the rules run: simplify keeps the shape it was given.
        val rel =
          Rel.Aggregate(Rel.ElemScan(), Vector(0), measures, None)
        Optimize.simplify(rel) shouldBe rel
      case other => fail(s"expected a kindless group over an element scan, got $other")
  }

  it should "lower to the SQL group operator for value-countbykey" in {
    route(
      ints.filterValues((value: Int) => value >= 0).countByKey,
      "select k, count(*) from t where v >= 0 group by k",
    )
  }

  it should "lower to the SQL group operator for filter-countbykey" in {
    route(
      filtered.countByKey,
      "select k, count(*) from t where k - k / 3 * 3 <> 0 and v >= 0 group by k",
    )
  }

  it should "lower to the SQL group operator for filter-keymod" in {
    route(
      filtered.mapIntKey((key: Int) => key % 100).countByKey,
      "select k - k / 100 * 100, count(*) from t where k - k / 3 * 3 <> 0 and v >= 0 " +
        "group by k - k / 100 * 100",
    )
  }

  /**
   * The typed count lowers to the classic bundle on the key column, while a SQL `count(*)` lowers
   * to the count-only group list (no sum/min/max of the key, which could overflow a long). At this
   * size both arms run the same fused group fold: one shared entry, one fold per arm.
   */
  private def route(
      counted: Dataset[(Int, Int)],
      sql: String,
  ): Unit =
    val query = QueryContext.compatibility
    val typedOp = PhysicalPlanner
      .lower(counted.plan, query)
      .getOrElse(fail("typed countByKey did not lower"))
    countGroupOf(typedOp) match
      case Some(group) => assertCountBundle(group)
      case None => fail(s"typed countByKey is not the SQL group operator: ${typedOp.shape}")
    val sqlOp = PhysicalPlanner
      .lower(sqlPlan(sql).plan, query)
      .getOrElse(fail(s"SQL group did not lower: $sql"))
    sqlCountGroupOf(sqlOp) match
      case Some(group) =>
        group.keys.length shouldBe 1
        group.measures shouldBe Vector.empty[Measure]
      case None => fail(s"SQL group is not the count-only list: ${sqlOp.shape}")
    RunColumns.resetFoldedGroupsForTest()
    counted.collect()
    RunColumns.foldedGroupsForTest shouldBe 1
    RunColumns.resetFoldedGroupsForTest()
    QueryContext.run(query) { context =>
      Executor.batches(sqlOp, context).map(_.length.toLong).sum
    }
    // A count-only SQL group takes the listed kernel, not the fused fold.
    RunColumns.foldedGroupsForTest shouldBe 0

  /**
   * The classic count bundle on the group key column: the key is the measure, and nothing else is
   * asked for. The ordinal is the group key of each tree — the pair stack's key column for the
   * typed count, the grouped expression's column for a SQL key mod.
   */
  private def assertCountBundle(
      group: PhysicalOp.WideGroup,
  ): Unit =
    val PhysicalOp.WideGroup(_, key, measure, key2, distinct, textMin) = group
    key shouldBe measure
    (key2, distinct, textMin) shouldBe ((Option.empty[Int], Option.empty[Int], Option.empty[Int]))

  private def sqlPlan(sql: String) =
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Rows(result) => result
      case other => fail(s"expected rows for $sql, got $other")

  /** The first [[PhysicalOp.WideGroup]] under the output projection of a lowered tree. */
  private def countGroupOf(op: PhysicalOp): Option[PhysicalOp.WideGroup] = op match
    case group: PhysicalOp.WideGroup => Some(group)
    case PhysicalOp.WideProject(child, _, _) => countGroupOf(child)
    case PhysicalOp.WideSort(child, _) => countGroupOf(child)
    case PhysicalOp.WideLimit(child, _, _) => countGroupOf(child)
    case _ => None

  /** The first [[PhysicalOp.WideGroupList]] under the output projection of a lowered tree. */
  private def sqlCountGroupOf(op: PhysicalOp): Option[PhysicalOp.WideGroupList] = op match
    case group: PhysicalOp.WideGroupList => Some(group)
    case PhysicalOp.WideProject(child, _, _) => sqlCountGroupOf(child)
    case PhysicalOp.WideSort(child, _) => sqlCountGroupOf(child)
    case PhysicalOp.WideLimit(child, _, _) => sqlCountGroupOf(child)
    case _ => None
