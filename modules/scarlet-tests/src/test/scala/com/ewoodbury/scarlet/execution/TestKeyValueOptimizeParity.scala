package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Optimize parity pins for the four pair calls stored on [[Rel]] by #917, #918, and #919:
 * `filterKeys`, `filterValues`, `mapValues`, and `mapIntKey`. A typed pair call stores a closure
 * where SQL stores an expression, so the two plans cannot be the same tree; what both APIs owe the
 * rules is the same treatment. Each typed plan comes out of [[Optimize.simplify]] unchanged, the
 * way its SQL twin does, and the rows are the SQL twin's rows. The last test pins the rule itself:
 * a filled-in pick no longer marks a node the rules must leave un-simplified, so a picked project
 * over an input the rules rewrite comes out with the input simplified.
 */
class TestKeyValueOptimizeParity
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

  "a typed filterKeys" should "reach Optimize like its SQL twin" in {
    val typed = ints.filterKeys((key: Int) => key % 3 != 0)
    passesOptimize(typed)
    val sql = "select k, v from t where k - k / 3 * 3 <> 0"
    sqlPassesOptimize(sql)
    pairRows(typed.collect().toList) shouldBe sqlRows(sql)
  }

  "a typed filterValues" should "reach Optimize like its SQL twin" in {
    val typed = ints.filterValues((value: Int) => value >= 0)
    passesOptimize(typed)
    val sql = "select k, v from t where v >= 0"
    sqlPassesOptimize(sql)
    pairRows(typed.collect().toList) shouldBe sqlRows(sql)
  }

  "a typed mapValues" should "reach Optimize like its SQL twin" in {
    val typed = ints.mapValues((value: Int) => value * 2)
    passesOptimize(typed)
    val sql = "select k, v * 2 from t"
    sqlPassesOptimize(sql)
    pairRows(typed.collect().toList) shouldBe sqlRows(sql)
  }

  "a typed mapIntKey" should "reach Optimize like its SQL twin" in {
    val typed = ints.mapIntKey((key: Int) => key % 100)
    passesOptimize(typed)
    val sql = "select k - k / 100 * 100, v from t"
    sqlPassesOptimize(sql)
    pairRows(typed.collect().toList) shouldBe sqlRows(sql)
  }

  "the rules" should "look inside a picked project" in {
    val spec = Vector(
      Expr.Opaque((value: Int) => value * 2, Vector(Expr.Col(0)), ColumnKind.Int32, "apply") ->
        "value",
    )
    // Two adjacent limits fuse into one, and the picked project keeps its spec and its pick. The
    // old skip returned the node untouched, double limit and all; typed pair queries are flat, so
    // this shape does not come from a typed call. It pins the rule's contract: a filled-in pick
    // names the output column, it is not a mark that says do not look inside.
    val picked =
      Rel.Project(Rel.Limit(Rel.Limit(Rel.ElemScan(), 5, 0), 3, 0), spec, Some(ColumnPick.Value))
    val fused = Rel.Project(Rel.Limit(Rel.ElemScan(), 3, 0), spec, Some(ColumnPick.Value))
    Optimize.simplify(picked) shouldBe fused
  }

  /** The typed plan is one flat element rel; simplify runs its rules over it and leaves it. */
  private def passesOptimize(typed: Dataset[?]): Unit =
    val typedRel = typed.plan match
      case Plan.RelOp(rel, _) => rel
      case other => fail(s"expected a relational plan, got $other")
    Optimize.simplify(typedRel) shouldBe typedRel

  /** The SQL twin's bound plan also comes out of simplify unchanged. */
  private def sqlPassesOptimize(sql: String): Unit =
    val sqlRel = sqlPlan(sql).plan match
      case Plan.RelOp(rel, _) => rel
      case other => fail(s"expected a relational SQL plan, got $other")
    Optimize.simplify(sqlRel) shouldBe sqlRel

  private def sqlPlan(sql: String) =
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Rows(result) => result
      case other => fail(s"expected rows for $sql, got $other")

  private def sqlRows(sql: String): List[(Long, Long)] =
    sqlPlan(sql)
      .collect()
      .toList
      .map(row => (longOf(row, 0), longOf(row, 1)))
      .sorted

  private def pairRows(pairs: List[(Int, Int)]): List[(Long, Long)] =
    pairs.map((key, value) => (key.toLong, value.toLong)).sorted

  private def longOf(row: Row, ordinal: Int): Long =
    row.cells.lift(ordinal) match
      case Some(Cell.Int32(value)) => value.toLong
      case Some(Cell.Int64(value)) => value
      case other => fail(s"expected a numeric cell at $ordinal, got $other")
