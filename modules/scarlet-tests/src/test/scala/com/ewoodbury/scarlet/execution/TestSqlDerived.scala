package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/** A parenthesized FROM item is its own select. A missing alias still binds. */
class TestSqlDerived
    extends AnyFlatSpec
    with Matchers
    with SqlBatch
    with SqlFixtureCells
    with SqlQueryCheck:

  "a derived table" should "filter before the outer query" in {
    run(
      """select c_custkey from (select c_custkey from customer where c_custkey > 1) c
        |order by c_custkey""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
  }

  "a column list" should "rename the inner output" in {
    run(
      """select k from (select c_custkey from customer) as renamed (k)
        |order by k""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
  }

  "a missing alias" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select c_custkey from (select c_custkey from customer) order by c_custkey",
      tables,
    )
  }

  "a different width" should "name the width" in {
    val failed = the[IllegalArgumentException] thrownBy {
      val _ = Sql.run(
        "select a from (select c_custkey from customer) as t (a, b)",
        tables,
      )
    }
    failed.getMessage should include("width")
  }

  "a derived join" should "count the orders of each customer" in {
    run(
      """select c_count, count(*) as custdist
        |from (
        |  select c_custkey, count(o_orderkey) as c_count
        |  from customer left outer join orders on c_custkey = o_custkey
        |  group by c_custkey
        |) as c_orders (c_custkey, c_count)
        |group by c_count
        |order by c_count""".stripMargin,
    ) shouldBe List(
      Vector(Cell.Int64(0L), Cell.Int64(1L)),
      Vector(Cell.Int64(1L), Cell.Int64(1L)),
      Vector(Cell.Int64(2L), Cell.Int64(1L)),
    )
  }

  /** Columnar and row. The statement's order is the assertion. */
  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "customer" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("c_custkey", Array(1, 2, 3))),
        1,
      ),
      "orders" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("o_orderkey", Array(10, 11, 12)),
          WideInput.ints("o_custkey", Array(1, 1, 2)),
        ),
        1,
      ),
    )
