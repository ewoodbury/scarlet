package com.ewoodbury.scarlet.execution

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
 * Assignment 74 pins: a Scala wide-row plan runs the existing [[Optimize]] rules the way a SQL
 * plan does. Every Scala wide transformation is built in [[WideRel.map]]; there the stored rel is
 * simplified under [[com.ewoodbury.scarlet.core.internal.EngineConfig]].optimize, the way
 * [[com.ewoodbury.scarlet.sql.SqlBind]] does, so `filterColumn`, `groupColumns`, and the wide sum
 * read a plan the rules have already run over. The pins: an existing rule (the
 * filter-below-project pushdown) rewrites a Scala column plan and keeps the same rows; with the
 * flag off the plan stays as it is today; grouped answers and wide sums read the same values with
 * the rule on and off; a project under a limit keeps the same rows across the rewrite; and the SQL
 * order-by rows, whose sort wrap is also built in [[WideRel.map]], do not move. Typed element
 * plans never reach [[WideRel.map]] (they are not `Plan[Row]`), and [[Optimize]] keeps their kind,
 * pick, function, and place anyway — TestSetOpKindlessParity pins the rules leave a typed plan
 * unchanged.
 */
class TestWideOptimizeParity extends AnyFlatSpec with Matchers with ConfLifecycle:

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
        optimize = true,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  private val greater0 = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(0))

  private def table: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(-1, 1, 2)), WideInput.ints("q", Array(9, 3, 4))),
      2,
    )

  private def firstInts(collection: Dataset[Row]): List[Int] =
    collection
      .collect()
      .toList
      .map(row =>
        row.cells.headOption match
          case Some(Cell.Int32(value)) => value
          case other => fail(s"expected an int cell, got $other"),
      )

  private def cells(collection: Dataset[Row]): List[Vector[Cell]] =
    collection.collect().toList.map(_.cells)

  private def relOf(collection: Dataset[?]): Rel =
    collection.plan match
      case Plan.RelOp(rel, _) => rel
      case other => fail(s"expected a relational plan, got $other")

  "a Scala column plan" should "have the filter pushed below the project and keep the rows" in {
    val optimized = table
      .projectColumns(Vector(0 -> "n"))
      .filterColumn(0, greater0)
    relOf(optimized) match
      case Rel.Project(Rel.Filter(_, column, compare), spec, None)
          if column == 0 && compare == greater0 && spec == Vector(Expr.Col(0) -> "n") =>
        succeed
      case other =>
        fail(s"expected the filter below the project, the way Optimize pushes it, got $other")
    firstInts(optimized).sorted shouldBe List(1, 2)
    EngineConfig.set(originalConf.copy(optimize = false))
    val plain = table
      .projectColumns(Vector(0 -> "n"))
      .filterColumn(0, greater0)
    relOf(plain) match
      case Rel.Filter(Rel.Project(_, _, None), column, _) if column == 0 => succeed
      case other => fail(s"expected the filter above the project with the rule off, got $other")
    firstInts(plain).sorted shouldBe firstInts(optimized).sorted
  }

  it should "keep the grouped answers with the rule on and with the rule off" in {
    val groupedOn = table.filterColumn(0, greater0).groupColumns(0, 1)
    cells(groupedOn) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(1L), Cell.Int64(3L), Cell.Int32(3), Cell.Int32(3)),
      Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Int64(4L), Cell.Int32(4), Cell.Int32(4)),
    )
    EngineConfig.set(originalConf.copy(optimize = false))
    val groupedOff = table.filterColumn(0, greater0).groupColumns(0, 1)
    cells(groupedOff) shouldBe cells(groupedOn)
  }

  it should "read the same wide sums with the rule on and with the rule off" in {
    val sumOn = table.filterColumn(0, greater0).groupColumns(0, 1).sumLongColumn(2)
    sumOn shouldBe 7L
    EngineConfig.set(originalConf.copy(optimize = false))
    table.filterColumn(0, greater0).groupColumns(0, 1).sumLongColumn(2) shouldBe sumOn
  }

  it should "keep a limit below the project on the same rows" in {
    val limitedOn = table.projectColumns(Vector(0 -> "n")).limitColumns(1, 0)
    firstInts(limitedOn) shouldBe List(-1)
    EngineConfig.set(originalConf.copy(optimize = false))
    firstInts(table.projectColumns(Vector(0 -> "n")).limitColumns(1, 0)) shouldBe List(-1)
  }

  it should "keep the SQL order-by rows while the sort wrap is built" in {
    val on = sqlInts("select k from t order by k")
    on shouldBe List(-1, 1, 2)
    EngineConfig.set(originalConf.copy(optimize = false))
    sqlInts("select k from t order by k") shouldBe on
  }

  private def sqlInts(sql: String): List[Int] =
    Sql.run(sql, Map("t" -> table)) match
      case QueryResult.Rows(result) => firstInts(result)
      case other => fail(s"expected rows for $sql, got $other")
