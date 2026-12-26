package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Optimize, Plan, Rel, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Parity pins for the typed union before it moves onto SQL's kindless node (67). A typed union
 * stores `Rel.Union` over two `ElemScan` placeholders; SQL `UNION ALL` stores the same node
 * kindless over its wide rels. The rules of [[Optimize]] must leave the typed plan unchanged the
 * way they leave the SQL plan unchanged, both must lower to the same `PhysicalOp.Union`, and the
 * typed rows must equal the SQL twin's rows — duplicates kept, empty inputs empty on both routes.
 * These pins hold before the kind field is removed and after: the execution path is the same
 * operator, so the results, order, and partitioning cannot move.
 */
class TestUnionKindlessParity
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
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    super.afterEach()

  private def ints: Dataset[Int] = DatasetPlans.fromIterable(Seq(1, 2, 3, 2), 2)

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("v", Array(1, 2, 3, 2))), 2)

  "the typed union" should "reach Optimize unchanged like its SQL twin" in {
    // The rules run over the typed plan the way they run over the SQL plan, and both come out
    // unchanged: a plain union carries no rewrite.
    Optimize.simplify(relOf(ints.union(ints))) shouldBe relOf(ints.union(ints))
    val sqlRel = relOf(sqlPlan("select v from t union all select v from t"))
    Optimize.simplify(sqlRel) shouldBe sqlRel
  }

  it should "lower to the operator the SQL union runs" in {
    PhysicalPlanner.lower(ints.union(ints).plan).map(_.shape) shouldBe
      PhysicalPlanner.lower(sqlPlan("select v from t union all select v from t").plan).map(_.shape)
  }

  it should "return the SQL twin's rows with duplicates kept" in {
    ints.union(ints).collect().toList.sorted shouldBe
      sqlRows("select v from t union all select v from t").sorted
  }

  it should "match the row path on the same rows" in {
    val columnar = ints.union(ints).collect()
    columnar shouldBe onRows(ints.union(ints).collect())
    // Four rows unioned with the same four rows: eight rows, duplicates kept.
    columnar.toList.sorted shouldBe Seq(1, 1, 2, 2, 2, 2, 3, 3)
  }

  it should "stay empty on both routes when both sides are empty" in {
    val bothEmpty = DatasetPlans
      .fromIterable(Seq.empty[Int], 2)
      .union(DatasetPlans.fromIterable(Seq.empty[Int], 1))
    bothEmpty.collect() shouldBe Seq.empty[Int]
    bothEmpty.collect() shouldBe onRows(bothEmpty.collect())
  }

  private def relOf(collection: Dataset[?]): Rel =
    collection.plan match
      case Plan.RelOp(rel, _, _) => rel
      case other => fail(s"expected a relational plan, got $other")

  private def sqlPlan(sql: String) =
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Rows(result) => result
      case other => fail(s"expected rows for $sql, got $other")

  private def sqlRows(sql: String): List[Int] =
    sqlPlan(sql)
      .collect()
      .toList
      .map(row =>
        row.cells.lift(0) match
          case Some(Cell.Int32(value)) => value
          case Some(Cell.Int64(value)) => value.toInt
          case other => fail(s"expected a numeric cell, got $other"),
      )

  private def onRows[A](body: => A): A =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally EngineConfig.set(saved)
