package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * count(distinct <expr>) binds the expression, then the existing distinct-count path. Rows and
 * scalar values match optimize off, the row path, and DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlCountDistinctExpr extends AnyFlatSpec with SqlBatch with SqlFixtureCheck:

  private def sameValue(sql: String, expected: Long): String =
    val (columnar, shape) = value(sql, optimize = true)
    val (plain, _) = value(sql, optimize = false)
    val (rowPath, _) = value(sql, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    DuckConformance.query(sql, tables, Set.empty) shouldBe List(Vector(Cell.Int64(expected)))
    shape

  private def value(sql: String, optimize: Boolean, columnar: Boolean = true): (Long, String) =
    EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Value(Some(result), rows) =>
        val plan = rows.plan
        (result, PhysicalPlanner.lower(plan).map(_.shape).getOrElse("none"))
      case QueryResult.Value(None, _) => fail(s"expected a value: $sql")
      case QueryResult.Rows(_) => fail(s"expected a value: $sql")

  // dups: 1,1,2,2,2,3,3
  "count distinct of an expression" should "count the unique results" in {
    val shape = sameValue("select count(distinct id + 1) from dups", 3L)
    shape should include("WideCompute")
  }

  it should "skip a null result" in {
    sameValue("select count(distinct id + 1) from nullable_ids", 2L) should include("WideCompute")
  }

  "a grouped count distinct of an expression" should "count unique results per key" in {
    val sql = "select k, count(distinct v + 1) as n from pairs group by k order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int64(1L)),
    )
    same(sql, expected) should include("WideCompute")
  }

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "dups" -> SqlTables.ints("id", Array(1, 1, 2, 2, 2, 3, 3)),
      "nullable_ids" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("id", Array(1, 1, 2, 0), Array(true, true, true, false)),
        ),
        1,
      ),
      "pairs" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 1, 2, 2)),
          WideInput.ints("v", Array(10, 10, 20, 30, 30)),
        ),
        1,
      ),
    )
