package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/** `ntile(n)` splits each partition into `n` buckets as evenly as possible. */
class TestNtileWindow862 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "ntile(2)" should "give the earlier bucket the extra row" in {
    val sql =
      "select k, q, ntile(2) over (order by k, q) as t from sales order by k, q"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(1)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(1)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int64(2)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int64(2)),
    )
    agreePaths(sql, expected, sales) should include("WideWindow")
  }

  "ntile(3)" should "balance the buckets over five rows" in {
    val sql =
      "select k, q, ntile(3) over (order by k, q) as t from sales order by k, q"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(1)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(2)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int64(2)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int64(3)),
    )
    agreePaths(sql, expected, sales) should include("WideWindow")
  }

  "ntile(4)" should "number each row in a distinct bucket when possible" in {
    val sql =
      "select k, q, ntile(4) over (order by k, q) as t from sales order by k, q"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(1)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(2)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int64(3)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int64(4)),
    )
    agreePaths(sql, expected, sales) should include("WideWindow")
  }

  "ntile with more buckets than rows" should "number rows by position" in {
    val sql =
      "select k, q, ntile(7) over (order by k, q) as t from sales order by k, q"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(2)),
      Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(3)),
      Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int64(4)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int64(5)),
    )
    agreePaths(sql, expected, sales) should include("WideWindow")
  }

  "a partitioned ntile" should "restart bucketing in each group" in {
    val sql =
      """select grp, k, ntile(2) over (partition by grp order by k) as t
        |from grouped
        |order by grp, k""".stripMargin
    val expected = List(
      Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int64(1)),
      Vector(Cell.Utf8("a"), Cell.Int32(3), Cell.Int64(2)),
      Vector(Cell.Utf8("b"), Cell.Int32(1), Cell.Int64(1)),
      Vector(Cell.Utf8("b"), Cell.Int32(2), Cell.Int64(2)),
    )
    agreePaths(sql, expected, grouped) should include("WideWindow")
  }

  "ntile(0)" should "name the node" in {
    refused("select k, ntile(0) over (order by k) as t from sales", "a window function", sales)
  }

  "ntile(-1)" should "name the node" in {
    refused("select k, ntile(-1) over (order by k) as t from sales", "a window function", sales)
  }

  "a non-literal ntile argument" should "name the node" in {
    refused("select k, ntile(k) over (order by k) as t from sales", "a window function", sales)
  }

  "a frame on ntile" should "name the node" in {
    refused(
      "select k, ntile(2) over (order by k rows between unbounded preceding and current row) as t from sales",
      "a window function",
      sales,
    )
  }

  private def sales: Map[String, Dataset[Row]] =
    Map(
      "sales" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2, 2, 3)),
          WideInput.ints("q", Array(10, 1, 4, 5, 7)),
        ),
        1,
      ),
    )

  private def grouped: Map[String, Dataset[Row]] =
    Map(
      "grouped" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.strings("grp", Array("a", "a", "a", "b", "b")),
          WideInput.ints("k", Array(1, 2, 3, 1, 2)),
        ),
        1,
      ),
    )
