package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SuiteFixtures.dayOf
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * TPC-H 9 and 11 with decimal money columns, as the SF1 Parquet files carry them. Subtracting a
 * Decimal(18,2) product from a Decimal(18,4) product must not be refused at kind time.
 */
class TestSqlDecimalProfit extends AnyFlatSpec with Matchers with SqlBatch:

  private def run(sql: String, tables: Map[String, Dataset[Row]]): List[Vector[Cell]] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) => rows.collect().toVector.map(_.cells).toList
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  "query 9 with decimals" should "subtract the supply cost from the discounted price" in {
    val tables = Map(
      "part" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("p_partkey", Array(1, 2)),
          WideInput.strings("p_name", Array("green widget", "red box")),
        ),
        1,
      ),
      "supplier" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("s_suppkey", Array(10)),
          WideInput.ints("s_nationkey", Array(1)),
        ),
        1,
      ),
      "lineitem" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("l_orderkey", Array(1, 2)),
          WideInput.ints("l_partkey", Array(1, 1)),
          WideInput.ints("l_suppkey", Array(10, 10)),
          WideInput.decimals("l_extendedprice", 15, 2, Array(1000L, 2000L)),
          WideInput.decimals("l_discount", 15, 2, Array(5L, 10L)),
          WideInput.ints("l_quantity", Array(2, 1)),
        ),
        1,
      ),
      "partsupp" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("ps_partkey", Array(1, 2)),
          WideInput.ints("ps_suppkey", Array(10, 10)),
          WideInput.decimals("ps_supplycost", 15, 2, Array(300L, 100L)),
        ),
        1,
      ),
      "orders" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("o_orderkey", Array(1, 2)),
          WideInput.ints("o_orderdate", Array(dayOf("1995-06-01"), dayOf("1995-07-01"))),
        ),
        1,
      ),
      "nation" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("n_nationkey", Array(1)),
          WideInput.strings("n_name", Array("BRAZIL")),
        ),
        1,
      ),
    )
    run(
      """select nation, o_year, sum(amount) as sum_profit
        |from (select n_name as nation, extract(year from o_orderdate) as o_year,
        |  l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity as amount
        |  from part, supplier, lineitem, partsupp, orders, nation
        |  where s_suppkey = l_suppkey and ps_suppkey = l_suppkey and ps_partkey = l_partkey
        |  and p_partkey = l_partkey and o_orderkey = l_orderkey and s_nationkey = n_nationkey
        |  and p_name like '%green%') as profit
        |group by nation, o_year order by nation, o_year desc""".stripMargin,
      tables,
    ) shouldBe List(Vector(Cell.Utf8("BRAZIL"), Cell.Int32(1995), Cell.Decimal(18, 4, 185000L)))
  }

  "query 11 with decimals" should "keep parts above a fraction of the German total" in {
    val tables = Map(
      "partsupp" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("ps_partkey", Array(1, 2, 1)),
          WideInput.ints("ps_suppkey", Array(1, 1, 2)),
          WideInput.decimals("ps_supplycost", 15, 2, Array(999999L, 500000L, 999999L)),
          WideInput.ints("ps_availqty", Array(50, 50, 50)),
        ),
        1,
      ),
      "supplier" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("s_suppkey", Array(1, 2)),
          WideInput.ints("s_nationkey", Array(1, 2)),
        ),
        1,
      ),
      "nation" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("n_nationkey", Array(1, 2)),
          WideInput.strings("n_name", Array("GERMANY", "FRANCE")),
        ),
        1,
      ),
    )
    run(
      """select ps_partkey, sum(ps_supplycost * ps_availqty) as value
        |from partsupp, supplier, nation
        |where ps_suppkey = s_suppkey and s_nationkey = n_nationkey and n_name = 'GERMANY'
        |group by ps_partkey
        |having sum(ps_supplycost * ps_availqty) > (
        |  select sum(ps_supplycost * ps_availqty) * 0.0001
        |  from partsupp, supplier, nation
        |  where ps_suppkey = s_suppkey and s_nationkey = n_nationkey and n_name = 'GERMANY')
        |order by value desc""".stripMargin,
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 2, 49999950L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 2, 25000000L)),
    )
  }
