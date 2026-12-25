package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * A Q7-shaped OR filter over two nation inputs must not stack a Project/Filter pair on a scan once
 * per join push: the necessary-condition push is idempotent, so the bound physical plan keeps at
 * most two WideCompute/WideFilter pairs above any scan.
 */
class TestSqlProjectFilterChain extends AnyFlatSpec with Matchers with SqlBatch:

  "a q7-like or filter" should "not stack project/filter pairs and match the row path" in {
    val tables: Map[String, Dataset[Row]] = Map(
      "nation" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("n_nationkey", Array(1, 2, 3)),
          WideInput.strings("n_name", Array("FRANCE", "GERMANY", "CHINA")),
        ),
        1,
      ),
      "cust" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("c_custkey", Array(10, 20)),
          WideInput.ints("c_nationkey", Array(1, 2)),
        ),
        1,
      ),
      "orders" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("o_orderkey", Array(100, 200)),
          WideInput.ints("o_custkey", Array(10, 20)),
        ),
        1,
      ),
      "lineitem" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("l_orderkey", Array(100, 200)),
          WideInput.ints("l_suppkey", Array(5, 6)),
          WideInput.ints("l_quantity", Array(1, 2)),
        ),
        1,
      ),
      "supplier" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("s_suppkey", Array(5, 6)),
          WideInput.ints("s_nationkey", Array(1, 2)),
        ),
        1,
      ),
    )
    val sql =
      """select n1.n_name, n2.n_name, sum(l_quantity)
        |from supplier, lineitem, orders, cust, nation n1, nation n2
        |where l_orderkey = o_orderkey
        |  and o_custkey = c_custkey
        |  and c_nationkey = n1.n_nationkey
        |  and l_suppkey = s_suppkey
        |  and s_nationkey = n2.n_nationkey
        |  and ((n1.n_name = 'FRANCE' and n2.n_name = 'GERMANY')
        |    or (n1.n_name = 'GERMANY' and n2.n_name = 'FRANCE'))
        |group by n1.n_name, n2.n_name
        |order by n1.n_name, n2.n_name""".stripMargin
    val (columnar, plain, shape) = both(sql, tables)
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    shape should not be "none"
    // No scan may sit under three nested WideCompute/WideFilter pairs.
    val tripleNested =
      """WideCompute\(WideFilter\d*\(WideCompute\(WideFilter\d*\(WideCompute\(""".r
    tripleNested.findFirstIn(shape) shouldBe None
  }
