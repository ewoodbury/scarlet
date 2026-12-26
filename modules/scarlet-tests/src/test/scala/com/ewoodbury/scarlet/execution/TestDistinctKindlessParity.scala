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
 * Parity pins for the typed distinct before its kind retires (68). A typed distinct stores
 * `Rel.Distinct` over an `ElemScan` placeholder; SQL `SELECT DISTINCT` stores the same node
 * kindless over its wide rel. The rules of [[Optimize]] must leave the typed plan unchanged the
 * way they leave the SQL plan unchanged, the typed distinct must lower to the same
 * `Dedupe(Exchange(Scan))` tree its shape pins name, and the typed rows must equal the SQL twin's
 * rows — one of each value, empty input empty. These pins hold before the kind field is removed
 * and after: the execution path is the same operator, so the results, order, and partitioning
 * cannot move. The duplicates, `-0.0` with `0.0`, every `NaN`, and the one-null contracts stay
 * pinned by `TestDistinct`, which this move must not weaken.
 */
class TestDistinctKindlessParity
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

  private def ints: Dataset[Int] = DatasetPlans.fromIterable(Seq(1, 2, 2, 3, 1, 4, 4, 4), 3)

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.ints("v", Array(1, 2, 2, 3, 1, 4, 4, 4))), 3)

  "the typed distinct" should "reach Optimize unchanged like its SQL twin" in {
    // The rules run over the typed plan the way they run over the SQL plan, and both come out
    // unchanged: a plain distinct carries no rewrite.
    Optimize.simplify(relOf(ints.distinct())) shouldBe relOf(ints.distinct())
    val sqlRel = relOf(sqlPlan("select distinct v from t"))
    Optimize.simplify(sqlRel) shouldBe sqlRel
  }

  it should "lower to the Dedupe tree the shape pins name" in {
    PhysicalPlanner.lower(ints.distinct().plan).map(_.shape) shouldBe
      Some("Dedupe(Exchange(Scan))")
  }

  it should "return the SQL twin's rows, one of each value" in {
    ints.distinct().collect().toList.sorted shouldBe
      sqlRows("select distinct v from t").sorted
  }

  it should "match the row path across partitions" in {
    val columnar = ints.distinct().collect()
    columnar.toList.sorted shouldBe onRows(ints.distinct().collect()).toList.sorted
    columnar.toList.sorted shouldBe Seq(1, 2, 3, 4)
  }

  it should "stay empty when the input is empty" in {
    DatasetPlans.fromIterable(Seq.empty[Int], 2).distinct().collect() shouldBe Seq.empty[Int]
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
