package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/**
 * A reused CTE or shared subquery is cached as column arrays, not through a `Cell` round trip.
 * Results, nulls, and row order must match the uncached shapes, including an empty body and
 * `EXPLAIN` of a body that would fail if executed.
 */
class TestCteColumnarMaterialize extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def groupedTables(): Map[String, Dataset[Row]] =
    table(2)(
      WideInput.nullableInts("k", Array(1, 1, 2, 3, 3), Array(true, true, true, true, false)),
      WideInput.nullableInts("v", Array(10, 20, 30, 40, 50), Array(true, false, true, true, true)),
    )

  private val aggJoin =
    """with agg as (select k, sum(v) as s from t group by k)
      |select a.k, a.s, b.s from agg a join agg b on a.k = b.k order by a.k""".stripMargin

  "a grouped cte referenced twice" should "keep null measures and group sums" in {
    val (found, _) = rows(aggJoin, groupedTables(), optimize = true)
    found shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(10), Cell.Int64(10)),
      Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(30)),
      Vector(Cell.Int32(3), Cell.Int64(40), Cell.Int64(40)),
    )
  }

  "a shared subquery referenced twice" should "match the cte shape" in {
    val agg = "(select k, sum(v) as s from t group by k)"
    val (found, _) = rows(
      s"select a.x, a.sx, b.sy from $agg a(x, sx) join $agg b(y, sy) on a.x = b.y order by a.x",
      groupedTables(),
      optimize = true,
    )
    found shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(10), Cell.Int64(10)),
      Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(30)),
      Vector(Cell.Int32(3), Cell.Int64(40), Cell.Int64(40)),
    )
  }

  "a string-carrying cte referenced twice" should "keep dictionary values and nulls" in {
    val tables = table(2)(
      WideInput.ints("k", Array(1, 2, 3)),
      WideInput.nullableStrings("name", Array("a", "b", "c"), Array(true, false, true)),
    )
    val (found, _) = rows(
      """with p as (select k, name from t)
        |select a.k, a.name, b.name from p a join p b on a.k = b.k order by a.k""".stripMargin,
      tables,
      optimize = true,
    )
    found shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Utf8("a")),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Utf8("c"), Cell.Utf8("c")),
    )
  }

  "an empty cte referenced twice" should "return no rows" in {
    val tables = table(2)(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.ints("v", Array(10, 20, 30)),
    )
    val (found, _) = rows(
      """with e as (select id, v from t where id > 100)
        |select a.id, b.v from e a join e b on a.id = b.id order by a.id""".stripMargin,
      tables,
      optimize = true,
    )
    found shouldBe List.empty[Vector[Cell]]
  }

  "explain of a multiply-referenced cte" should "not execute it" in {
    val tables = table(2)(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.ints("v", Array(10, 20, 30)),
    )
    val sql =
      "with bad as (select id // 0 as id from t) " +
        "select a.id from bad a join bad b on a.id = b.id"
    Sql.explain(sql, tables).nonEmpty shouldBe true
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
    thrown.getMessage should include("divide by zero")
  }

end TestCteColumnarMaterialize
