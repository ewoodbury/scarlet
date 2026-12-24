package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns

/**
 * TPC-H 17. Yearly average is the small-quantity price divided by 7. The cutoff is 0.2 times the
 * average quantity of that part. A large line of the same part, and another brand, stay out.
 */
class TestSqlQ17 extends AnyFlatSpec with Matchers with TpchQuerySuite:

  "query 17" should "divide the small brand price by seven" in {
    val (columnar, plain, shape) = both(sql, tables)
    val expected = List(Vector(Cell.Float64(10.0)))
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe expected
    shape should not be "none"
  }

  protected def sql: String =
    """select sum(l_extendedprice) / 7.0 as avg_yearly
      |from lineitem, part
      |where p_partkey = l_partkey
      |and p_brand = 'Brand#23'
      |and p_container = 'MED BOX'
      |and l_quantity < (
      |  select 0.2 * avg(l_quantity)
      |  from lineitem
      |  where l_partkey = p_partkey)""".stripMargin

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "part" -> columns(
        WideInput.ints("p_partkey", Array(1, 2)),
        WideInput.strings("p_brand", Array("Brand#23", "Brand#12")),
        WideInput.strings("p_container", Array("MED BOX", "SM BOX")),
      ),
      "lineitem" -> columns(
        WideInput.ints("l_partkey", Array(1, 1, 2)),
        WideInput.decimals("l_quantity", 15, 2, Array(100L, 10000L, 1000000L)),
        WideInput.decimals("l_extendedprice", 15, 2, Array(7000L, 8000L, 99900L)),
      ),
    )
