package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.execution.SuiteFixtures.dayOf

/**
 * TPC-H 12 ship modes. Mail is urgent. Ship is not. A late receipt and a truck stay out.
 */
class TestSqlQ12 extends AnyFlatSpec with Matchers with TpchQuerySuite:

  "query 12" should "count urgent lines by ship mode" in {
    val columnar = cells(columnar = true)
    val plain = cells(columnar = false)
    columnar shouldBe plain
    columnar shouldBe List(
      Vector(Cell.Utf8("MAIL"), Cell.Int64(1L), Cell.Int64(0L)),
      Vector(Cell.Utf8("SHIP"), Cell.Int64(0L), Cell.Int64(1L)),
    )
  }

  protected def sql: String =
    """select l_shipmode,
      |sum(case when o_orderpriority = '1-URGENT'
      |or o_orderpriority = '2-HIGH' then 1 else 0 end) as high_line_count,
      |sum(case when o_orderpriority <> '1-URGENT'
      |and o_orderpriority <> '2-HIGH' then 1 else 0 end) as low_line_count
      |from orders, lineitem
      |where o_orderkey = l_orderkey
      |and l_shipmode in ('MAIL', 'SHIP')
      |and l_commitdate < l_receiptdate
      |and l_shipdate < l_commitdate
      |and l_receiptdate >= date '1994-01-01'
      |and l_receiptdate < date '1994-01-01' + interval '1' year
      |group by l_shipmode
      |order by l_shipmode""".stripMargin

  protected def tables: Map[String, Dataset[Row]] =
    val ship = dayOf("1994-06-01")
    val commit = ship + 1
    val receipt = ship + 2
    Map(
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(1, 2, 3, 4)),
        WideInput.strings(
          "o_orderpriority",
          Array("1-URGENT", "3-MEDIUM", "1-URGENT", "1-URGENT"),
        ),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_orderkey", Array(1, 2, 3, 4)),
        WideInput.strings("l_shipmode", Array("MAIL", "SHIP", "MAIL", "TRUCK")),
        WideInput.ints("l_shipdate", Array(ship, ship, ship, ship)),
        WideInput.ints("l_commitdate", Array(commit, commit, receipt, commit)),
        WideInput.ints("l_receiptdate", Array(receipt, receipt, commit, receipt)),
      ),
    )
