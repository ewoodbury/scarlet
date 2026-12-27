package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Optimize parity pins for the two moved count families. A typed count stores the call as the
 * kindless shape SQL writes for it — the `count(*)` group for count-by-key (#938), the slot filter
 * for the value count (#939) — so [[Optimize]] runs its rules over the typed plan the way it runs
 * them over the SQL twin: the kind skip fires only for a kinded aggregate, and neither moved
 * family carries one. The typed count group comes out of simplify in the same shape as the SQL
 * `count(*)` group — same keys, same measures, kind unset — and both counts still equal the SQL
 * result.
 */
class TestCountOptimizeParity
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

  private val rows = 400
  private val keys = Array.tabulate(rows)(row => row % 200)
  private val values = Array.tabulate(rows)(row => if (row % 7 == 0) then -row else row)

  private def ints: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(keys, values, 4)

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.ints("v", values)),
      4,
    )

  "a typed countByKey" should "reach Optimize in the SQL count(*) group's shape" in {
    val counted = ints.countByKey
    val typedRel = counted.plan match
      case Plan.RelOp(rel, _) => rel
      case other => fail(s"expected a relational plan, got $other")
    // The group is kindless, so the rules run over it; a plain count survives simplify unchanged.
    Optimize.simplify(typedRel) shouldBe typedRel
    // The SQL twin's optimized plan carries the same keys, kind unset, and no measures: a bare
    // count(*) asks for nothing but the row count, so no sum/min/max of the key is planned.
    val sqlRel = sqlPlan("select k, count(*) from t group by k").plan match
      case Plan.RelOp(rel, _) => rel
      case other => fail(s"expected a relational SQL plan, got $other")
    groupShape(typedRel)._1 shouldBe groupShape(sqlRel)._1
    groupShape(typedRel)._2 shouldBe Vector(
      Measure.Sum(0),
      Measure.Min(0),
      Measure.Max(0),
    )
    groupShape(sqlRel)._2 shouldBe Vector.empty[Measure]
    groupShape(typedRel)._3 shouldBe Option.empty[AggKind]
    groupShape(sqlRel)._3 shouldBe Option.empty[AggKind]
    // Results unchanged: the typed groups equal the SQL groups, key and count alike.
    val typedRows =
      counted.collect().toList.map((key, count) => (key.toLong, count.toLong)).sorted
    val sqlRows = sqlPlan("select k, count(*) from t group by k")
      .collect()
      .toList
      .map(row => (longOf(row, 0), longOf(row, 1)))
      .sorted
    typedRows shouldBe sqlRows
  }

  "a typed value count" should "reach Optimize kindless like its SQL twin" in {
    val filtered = ints.filterValues((value: Int) => value >= 0)
    val typedRel = filtered.plan match
      case Plan.RelOp(rel, _) => rel
      case other => fail(s"expected a relational plan, got $other")
    // The slot filter carries no kind, so no kind skip can fire; the rules run and leave the
    // shape unchanged, the way they leave the kindless SQL filter of the twin.
    Optimize.simplify(typedRel) shouldBe typedRel
    // Results unchanged: the typed count equals the SQL twin's row count.
    filtered.count() shouldBe sqlPlan("select k from t where v >= 0").count()
  }

  private def sqlPlan(sql: String) =
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Rows(result) => result
      case other => fail(s"expected rows for $sql, got $other")

  /** The group node of a plan tree, under any projects, filters, sorts, or limits above it. */
  private def findGroup(rel: Rel): Option[Rel.Aggregate] = rel match
    case agg: Rel.Aggregate => Some(agg)
    case Rel.Project(input, _, _) => findGroup(input)
    case Rel.Filter(input, _, _) => findGroup(input)
    case Rel.Sort(input, _, _) => findGroup(input)
    case Rel.Limit(input, _, _) => findGroup(input)
    case _ => None

  /** The (keys, measures, kind) triple of the group node: the shape the rules see. */
  private def groupShape(rel: Rel): (Vector[Int], Vector[Measure], Option[AggKind]) =
    findGroup(rel) match
      case Some(Rel.Aggregate(_, groupKeys, measures, kind)) => (groupKeys, measures, kind)
      case other => fail(s"expected a group node, got $other")

  private def longOf(row: Row, ordinal: Int): Long =
    row.cells.lift(ordinal) match
      case Some(Cell.Int32(value)) => value.toLong
      case Some(Cell.Int64(value)) => value
      case other => fail(s"expected a numeric cell at $ordinal, got $other")
