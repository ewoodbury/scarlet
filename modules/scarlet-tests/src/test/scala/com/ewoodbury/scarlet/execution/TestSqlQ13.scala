package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns

/**
 * TPC-H 13: customers ranked by how many orders they placed, after a left outer join that drops
 * comments matching special requests. A customer with no remaining order stays at count zero.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlQ13 extends AnyFlatSpec with TpchQuerySuite with SqlQueryCheck:

  "query 13" should "rank customers by how many orders they placed" in {
    val expected = List(
      Vector(Cell.Int64(0L), Cell.Int64(3L)),
      Vector(Cell.Int64(2L), Cell.Int64(2L)),
      Vector(Cell.Int64(1L), Cell.Int64(2L)),
    )
    agreePaths(
      sql,
      expected,
      tables,
    ) shouldBe "WideProject(WideSort(WideGroupList(WideProject(WideGroupList(WideProject(WideBroadcastLeftJoin(Scan,WideProject(WideFilter2(Scan)))))))))"
  }

  protected def sql: String =
    """select c_count, count(*) as custdist
      |from (
      |  select c_custkey, count(o_orderkey) as c_count
      |  from customer left outer join orders on c_custkey = o_custkey
      |  and o_comment not like '%special%requests%'
      |  group by c_custkey
      |) as c_orders (c_custkey, c_count)
      |group by c_count
      |order by custdist desc, c_count desc""".stripMargin

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "customer" -> columns(WideInput.ints("c_custkey", Array(1, 2, 3, 4, 5, 6, 7))),
      "orders" -> columns(
        WideInput.ints("o_orderkey", Array(10, 11, 12, 13, 14, 15, 16, 17, 18)),
        WideInput.ints("o_custkey", Array(1, 1, 1, 2, 3, 3, 4, 6, 7)),
        WideInput.nullableStrings(
          "o_comment",
          Array(
            "ok",
            "special requests",
            "hello",
            "special requests only",
            "fine",
            "also",
            "gone",
            "ok",
            "ship",
          ),
          Array(true, true, true, true, true, true, false, true, true),
        ),
      ),
    )
