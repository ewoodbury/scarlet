package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.execution.SuiteFixtures.dayOf

/**
 * TPC-H 3 groups by the lineitem order key after the comma join drops that right key. Revenue sits
 * between the order key and the order date. Building orders before the cutoff, shipped after it.
 */
class TestSqlQ3 extends AnyFlatSpec with Matchers with TpchQuerySuite:

  "query 3" should "rank building orders by revenue" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(Cell.Int32(10), Cell.Int64(40L), Cell.Int32(dayOf("1995-03-01")), Cell.Int32(0)),
      Vector(Cell.Int32(13), Cell.Int64(15L), Cell.Int32(dayOf("1995-02-01")), Cell.Int32(1)),
    )
  }

  protected def sql: String =
    """select l_orderkey,
      |sum(l_extendedprice * (1 - l_discount)) as revenue,
      |o_orderdate, o_shippriority
      |from customer, orders, lineitem
      |where c_mktsegment = 'BUILDING'
      |and c_custkey = o_custkey
      |and l_orderkey = o_orderkey
      |and o_orderdate < date '1995-03-15'
      |and l_shipdate > date '1995-03-15'
      |group by l_orderkey, o_orderdate, o_shippriority
      |order by revenue desc, o_orderdate
      |limit 10""".stripMargin

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "customer" -> columns(
        WideInput.ints("c_custkey", Array(1, 2)),
        WideInput.strings("c_mktsegment", Array("BUILDING", "AUTOMOBILE")),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(10, 11, 12, 13)),
        WideInput.ints("o_custkey", Array(1, 1, 2, 1)),
        WideInput.ints(
          "o_orderdate",
          Array(
            dayOf("1995-03-01"),
            dayOf("1995-03-20"),
            dayOf("1995-03-01"),
            dayOf("1995-02-01"),
          ),
        ),
        WideInput.ints("o_shippriority", Array(0, 0, 0, 1)),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(10, 10, 11, 12, 13, 13)),
        WideInput.ints(
          "l_shipdate",
          Array(
            dayOf("1995-03-20"),
            dayOf("1995-03-10"),
            dayOf("1995-04-01"),
            dayOf("1995-04-01"),
            dayOf("1995-04-01"),
            dayOf("1995-04-02"),
          ),
        ),
        WideInput.ints("l_extendedprice", Array(40, 99, 50, 7, 10, 5)),
        WideInput.ints("l_discount", Array(0, 0, 0, 0, 0, 0)),
      ),
    )
