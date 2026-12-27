package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/** SQL steps build one Rel tree and simplify once, with the same results (609). */
final class TestSqlBindRelOnce609 extends AnyFlatSpec with Matchers with SqlBatch:

  private val input: Map[String, Dataset[Row]] = Map(
    "orders" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("o_orderkey", Array(1, 2, 3, 4)),
        WideInput.ints("o_custkey", Array(10, 10, 20, 20)),
        WideInput.ints("o_total", Array(100, 200, 300, 400)),
      ),
      2,
    ),
    "customers" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("c_custkey", Array(10, 20)),
        WideInput.ints("c_nation", Array(1, 2)),
      ),
      1,
    ),
  )

  "a join, filter, compute, and group" should "match the row oracle and the expected rows" in {
    val (columnar, plain, _) = both(
      """select c_nation, count(*) as n, sum(o_total * 2) as doubled
        |from orders, customers
        |where o_custkey = c_custkey and o_total > 150
        |group by c_nation
        |order by c_nation""".stripMargin,
      input,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int64(1L), Cell.Int64(400L)),
      Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(1400L)),
    )
  }

  "a filter, compute, and project" should "match the row oracle" in {
    val (columnar, plain, _) = both(
      "select o_orderkey, o_total + 1 as bumped from orders where o_total >= 200 order by o_orderkey",
      input,
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe List(
      Vector(Cell.Int32(2), Cell.Int32(201)),
      Vector(Cell.Int32(3), Cell.Int32(301)),
      Vector(Cell.Int32(4), Cell.Int32(401)),
    )
  }
