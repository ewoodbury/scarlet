package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/**
 * A non-recursive CTE referenced more than once is executed once per statement and reused; a
 * single reference keeps the lazy path, and a second statement execution sees current data.
 */
class TestSqlCteReuse extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(ids: Array[Int], values: Array[Int]): Map[String, Dataset[Row]] =
    table(2)(
      WideInput.ints("id", ids),
      WideInput.ints("v", values),
    )

  "a cte referenced twice" should "give the same rows as two separate executions" in {
    val sql =
      """with big as (select id, v from t where v > 10)
        |select a.id, b.v from big a join big b on a.id = b.id order by a.id""".stripMargin
    val (found, _) = rows(sql, input(Array(1, 2, 3, 4), Array(5, 20, 30, 40)), optimize = true)
    found shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(20)),
      Vector(Cell.Int32(3), Cell.Int32(30)),
      Vector(Cell.Int32(4), Cell.Int32(40)),
    )
  }

  it should "reuse a limited cte for both references" in {
    val sql =
      """with first_two as (select id from t order by id limit 2)
        |select id from first_two
        |union all
        |select id from first_two
        |order by id""".stripMargin
    val (found, _) = rows(
      sql,
      input(Array(3, 1, 2, 4), Array(0, 0, 0, 0)),
      optimize = true,
    )
    found shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(2)),
    )
  }

  it should "reuse a cte through a later cte" in {
    val sql =
      """with big as (select id, v from t where v > 10),
        |     doubled as (select id, v from big)
        |select id, v from doubled order by id""".stripMargin
    val (found, _) = rows(sql, input(Array(1, 2, 3), Array(5, 20, 30)), optimize = true)
    found shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(20)),
      Vector(Cell.Int32(3), Cell.Int32(30)),
    )
  }

  it should "see updated data on a second execution" in {
    val sql = "with big as (select id from t where id > 1) select id from big order by id"
    val first = rows(sql, input(Array(1, 2, 3), Array(0, 0, 0)), optimize = true)._1
    val second = rows(sql, input(Array(1, 5, 6), Array(0, 0, 0)), optimize = true)._1
    first shouldBe List(Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    second shouldBe List(Vector(Cell.Int32(5)), Vector(Cell.Int32(6)))
  }

  /**
   * Each body divides by zero, so executing or materializing the multiply-referenced inner CTE
   * fails. Explain must only plan, so it succeeds; running the statement still fails.
   */
  "explain of a nested multiply-referenced cte" should "not execute it inside a derived table" in {
    val sql =
      "select id from (with bad as (select id // 0 as id from t) " +
        "select a.id from bad a join bad b on a.id = b.id) d"
    val tables = input(Array(1, 2, 3), Array(0, 0, 0))
    Sql.explain(sql, tables).nonEmpty shouldBe true
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
    thrown.getMessage should include("divide by zero")
  }

  it should "not execute it inside a cte body" in {
    val sql =
      "with outer_cte as (with bad as (select id // 0 as id from t) " +
        "select a.id from bad a join bad b on a.id = b.id) select id from outer_cte"
    val tables = input(Array(1, 2, 3), Array(0, 0, 0))
    Sql.explain(sql, tables).nonEmpty shouldBe true
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
    thrown.getMessage should include("divide by zero")
  }

  it should "not execute it inside a scalar subquery" in {
    val sql =
      "select id, (with bad as (select id // 0 as id from t) " +
        "select max(a.id) from bad a join bad b on a.id = b.id) as m from t"
    val tables = input(Array(1, 2, 3), Array(0, 0, 0))
    Sql.explain(sql, tables).nonEmpty shouldBe true
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
    thrown.getMessage should include("divide by zero")
  }
