package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns

/**
 * TPC-H 11. Supply cost times available quantity, for Germany, above a fraction of that total. The
 * fraction is a decimal. A France row stays out. The value sort lowers onto Executor.
 */
class TestSqlQ11 extends AnyFlatSpec with Matchers with TpchQuerySuite:

  "query 11" should "keep the German parts above the fraction" in {
    val (columnar, plain, shape) = both(sql, tables)
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(38, 2, 100000L)),
      Vector(Cell.Int32(2), Cell.Decimal(38, 2, 50000L)),
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe expected
    // The groups are made once, ahead of this plan, because their total is needed first.
    shape shouldBe "WideProject(WideSort(WideFilter2(Scan)))"
    val from = sql.indexOf("(\n  select sum")
    val until = sql.indexOf("order by value")
    val fixed = sql.substring(0, from) + "0.15 " + sql.substring(until)
    val (same, _, joined) = both(fixed, tables)
    same.map(_.cells) shouldBe expected
    joined shouldBe "WideProject(WideSort(WideFilter2(WideGroupList(WideCompute(WideHashJoin(Scan,WideBroadcastJoin(Scan,WideProject(WideFilter1(Scan)))))))))"
  }

  "query 11 with a trailing-zero fraction" should "keep the exact scaled product" in {
    val query =
      """select ps_partkey, sum(ps_supplycost * ps_availqty) as value
        |from partsupp, supplier, nation
        |where ps_suppkey = s_suppkey
        |and s_nationkey = n_nationkey
        |and n_name = 'GERMANY'
        |group by ps_partkey
        |having sum(ps_supplycost * ps_availqty) > (
        |  select sum(ps_supplycost * ps_availqty) * 0.0001000000
        |  from partsupp, supplier, nation
        |  where ps_suppkey = s_suppkey
        |  and s_nationkey = n_nationkey
        |  and n_name = 'GERMANY')
        |order by value desc""".stripMargin
    val big = Map(
      "partsupp" -> columns(
        WideInput.ints("ps_partkey", Array(1, 2)),
        WideInput.ints("ps_suppkey", Array(1, 1)),
        WideInput.decimals(
          "ps_supplycost",
          15,
          2,
          Array(600_000_000_000L, 500_000_000_000L),
        ),
        WideInput.ints("ps_availqty", Array(10, 10)),
      ),
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(1)),
        WideInput.ints("s_nationkey", Array(1)),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1)),
        WideInput.strings("n_name", Array("GERMANY")),
      ),
    )
    val (columnar, plain, shape) = both(query, big)
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(38, 2, 6_000_000_000_000L)),
      Vector(Cell.Int32(2), Cell.Decimal(38, 2, 5_000_000_000_000L)),
    )
    columnar.map(_.cells) shouldBe plain.map(_.cells)
    columnar.map(_.cells) shouldBe expected
    shape should not be "none"
  }

  protected def sql: String =
    """select ps_partkey, sum(ps_supplycost * ps_availqty) as value
      |from partsupp, supplier, nation
      |where ps_suppkey = s_suppkey
      |and s_nationkey = n_nationkey
      |and n_name = 'GERMANY'
      |group by ps_partkey
      |having sum(ps_supplycost * ps_availqty) > (
      |  select sum(ps_supplycost * ps_availqty) * 0.0001
      |  from partsupp, supplier, nation
      |  where ps_suppkey = s_suppkey
      |  and s_nationkey = n_nationkey
      |  and n_name = 'GERMANY')
      |order by value desc""".stripMargin

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "partsupp" -> columns(
        WideInput.ints("ps_partkey", Array(1, 2, 1)),
        WideInput.ints("ps_suppkey", Array(1, 1, 2)),
        WideInput.decimals("ps_supplycost", 15, 2, Array(10000L, 5000L, 10000L)),
        WideInput.ints("ps_availqty", Array(10, 10, 10)),
      ),
      "supplier" -> columns(
        WideInput.ints("s_suppkey", Array(1, 2)),
        WideInput.ints("s_nationkey", Array(1, 2)),
      ),
      "nation" -> columns(
        WideInput.ints("n_nationkey", Array(1, 2)),
        WideInput.strings("n_name", Array("GERMANY", "FRANCE")),
      ),
    )
