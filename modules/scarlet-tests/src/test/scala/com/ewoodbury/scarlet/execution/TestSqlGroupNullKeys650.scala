package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** GROUP BY keeps a null key as its own group, on both the columnar and plain paths. */
class TestSqlGroupNullKeys650 extends AnyFlatSpec with Matchers with SqlBatch:

  "an int key" should "keep the null group" in {
    val sql = "select k, count(*) as c from t group by k order by c desc"
    val tables = table(1)(
      WideInput.nullableInts(
        "k",
        Array(1, 1, 0, 0, 0, 2),
        Array(true, true, false, false, false, true),
      ),
    )
    same(sql, tables) shouldBe List(
      Vector(Cell.Null, Cell.Int64(3L)),
      Vector(Cell.Int32(1), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int64(1L)),
    )
  }

  "a string key" should "keep the null group" in {
    val sql = "select k, count(*) as c from t group by k order by c desc"
    val tables = table(1)(
      WideInput.nullableStrings(
        "k",
        Array("a", "b", "b", "b", "c"),
        Array(true, true, true, true, false),
      ),
    )
    same(sql, tables) shouldBe List(
      Vector(Cell.Utf8("b"), Cell.Int64(3L)),
      Vector(Cell.Null, Cell.Int64(1L)),
      Vector(Cell.Utf8("a"), Cell.Int64(1L)),
    )
  }

  /** Both paths. The statement's order is the assertion. */
  private def same(sql: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    val columnar = run(sql, tables, columnar = true)
    val plain = run(sql, tables, columnar = false)
    columnar shouldBe plain
    columnar

  private def run(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        val shape = PhysicalPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
