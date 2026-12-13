package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.SuiteFixtures.dayOf

/**
 * TPC-H 14. Promo revenue is 100 times the discounted promo price, over every price, for September
 * 1995. A brass row and an October shipment stay in the denominator only when the window includes
 * them. Here the October row is out, so the ratio is 50.
 */
class TestSqlQ14 extends AnyFlatSpec with Matchers with SqlBatch:

  "query 14" should "report the September promo share" in {
    val (columnar, plain, shape) = both(sql, tables)
    val expected = List(Vector(Cell.Decimal(18, 6, 50000000L)))
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe expected
    shape should not be "none"
  }

  private def sql: String =
    """select 100.00 * sum(case when p_type like 'PROMO%'
      |then l_extendedprice * (1 - l_discount) else 0 end)
      |/ sum(l_extendedprice) as promo_revenue
      |from lineitem, part
      |where l_partkey = p_partkey
      |and l_shipdate >= date '1995-09-01'
      |and l_shipdate < date '1995-09-01' + interval '1' month""".stripMargin

  private def tables: Map[String, DistCollection[WideRow]] =
    val september = dayOf("1995-09-15")
    val october = dayOf("1995-10-01")
    Map(
      "lineitem" -> columns(
        WideInput.ints("l_partkey", Array(1, 2, 1)),
        WideInput.decimals("l_extendedprice", 15, 2, Array(10000L, 10000L, 10000L)),
        WideInput.decimals("l_discount", 12, 2, Array(0L, 0L, 0L)),
        WideInput.ints("l_shipdate", Array(september, september, october)),
      ),
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2)),
        WideInput.strings("p_type", Array("PROMO", "BRASS")),
      ),
    )

  private def columns(inputs: WideInput*): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs.toVector, 1)
