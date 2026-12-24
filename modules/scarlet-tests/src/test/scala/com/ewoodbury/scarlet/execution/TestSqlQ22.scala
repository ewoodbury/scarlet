package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * TPC-H 22. Country codes from the phone, above the average positive balance of those codes, with
 * no orders. A zero balance stays out of the average. A code outside the list stays out. The one
 * buyer of code 13 stays out.
 */
class TestSqlQ22 extends AnyFlatSpec with Matchers with TpchQuerySuite:

  "query 22" should "count the country above the average" in {
    val (columnar, plain, shape) = both(sql, tables)
    val expected = List(
      Vector(Cell.Utf8("13"), Cell.Int64(1L), Cell.Decimal(18, 2, 10000L)),
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe expected
    shape should not be "none"
  }

  protected def sql: String =
    """select cntrycode, count(*) as numcust, sum(c_acctbal) as totacctbal
      |from (
      |  select substring(c_phone from 1 for 2) as cntrycode, c_acctbal
      |  from customer
      |  where substring(c_phone from 1 for 2) in
      |    ('13', '31', '23', '29', '30', '18', '17')
      |  and c_acctbal > (
      |    select avg(c_acctbal) from customer
      |    where c_acctbal > 0.00
      |    and substring(c_phone from 1 for 2) in
      |      ('13', '31', '23', '29', '30', '18', '17'))
      |  and not exists (
      |    select * from orders where o_custkey = c_custkey)
      |) as custsale
      |group by cntrycode
      |order by cntrycode""".stripMargin

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "customer" -> columns(
        WideInput.ints("c_custkey", Array(1, 2, 3, 4, 5)),
        WideInput.strings(
          "c_phone",
          Array("13-100", "31-050", "13-010", "13-000", "99-080"),
        ),
        WideInput.decimals("c_acctbal", 15, 2, Array(10000L, 5000L, 1000L, 0L, 8000L)),
      ),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(10)),
        WideInput.ints("o_custkey", Array(3)),
      ),
    )

  private def columns(inputs: WideInput*): Dataset[Row] =
    DatasetPlans.ofColumns(inputs.toVector, 2)
