package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * `LAG` / `LEAD` with an offset and a default, matching DuckDB. Offset 0 reads the current row, a
 * negative offset reads in the opposite direction, and a partition shorter than the offset yields
 * the default. A default is cast to the value kind, rounding fractions, so a double, text, or
 * boolean default for an int column works. All queries run through [[SqlQueryCheck.agreePaths]]
 * (all execution paths plus the DuckDB oracle), including nulls.
 */
class TestLagLeadOffsetDefault876 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "lag and lead with offset 0" should "read the current row, null included" in {
    val sql =
      """select k,
        |  lag(i, 0, 99) over (order by k) as prev,
        |  lead(i, 0, 99) over (order by k) as next
        |from w
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(10)),
      Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(20)),
      Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int32(30)),
      Vector(Cell.Int32(4), Cell.Null, Cell.Null),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "lag and lead with a negative offset" should "read in the opposite direction" in {
    val sql =
      """select k,
        |  lag(i, -1) over (order by k) as next,
        |  lead(i, -1) over (order by k) as prev
        |from w
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(20), Cell.Null),
      Vector(Cell.Int32(2), Cell.Int32(30), Cell.Int32(10)),
      Vector(Cell.Int32(3), Cell.Null, Cell.Int32(20)),
      Vector(Cell.Int32(4), Cell.Null, Cell.Int32(30)),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "lag and lead in partitions shorter than the offset" should "yield the default" in {
    val sql =
      """select grp, k,
        |  lag(i, 1, 77) over (partition by grp order by k) as prev,
        |  lead(i, 1, 88) over (partition by grp order by k) as next
        |from w
        |order by grp, k""".stripMargin
    val expected = List(
      Vector(Cell.Utf8("a"), Cell.Int32(1), Cell.Int32(77), Cell.Int32(20)),
      Vector(Cell.Utf8("a"), Cell.Int32(2), Cell.Int32(10), Cell.Int32(88)),
      Vector(Cell.Utf8("b"), Cell.Int32(3), Cell.Int32(77), Cell.Int32(88)),
      Vector(Cell.Utf8("c"), Cell.Int32(4), Cell.Int32(77), Cell.Int32(88)),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "lag and lead without a default past the partition" should "yield null" in {
    val sql =
      """select k,
        |  lag(i, 99) over (order by k) as prev,
        |  lead(i, 99) over (order by k) as next
        |from w
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null, Cell.Null),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Null, Cell.Null),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "an int default from a double" should "round half away from zero" in {
    val sql =
      """select k,
        |  lag(i, 99, 1.5) over (order by k) as prev,
        |  lag(i, 99, -1.5) over (order by k) as away,
        |  lead(i, 99, 2.5) over (order by k) as next
        |from w
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(-2), Cell.Int32(3)),
      Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(-2), Cell.Int32(3)),
      Vector(Cell.Int32(3), Cell.Int32(2), Cell.Int32(-2), Cell.Int32(3)),
      Vector(Cell.Int32(4), Cell.Int32(2), Cell.Int32(-2), Cell.Int32(3)),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "an int default from text, a boolean, or a long" should "cast to int" in {
    val sql =
      """select k,
        |  lag(i, 99, '42') over (order by k) as text,
        |  lag(i, 99, true) over (order by k) as flag,
        |  lag(i, 99, 42) over (order by k) as whole
        |from w
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(42), Cell.Int32(1), Cell.Int32(42)),
      Vector(Cell.Int32(2), Cell.Int32(42), Cell.Int32(1), Cell.Int32(42)),
      Vector(Cell.Int32(3), Cell.Int32(42), Cell.Int32(1), Cell.Int32(42)),
      Vector(Cell.Int32(4), Cell.Int32(42), Cell.Int32(1), Cell.Int32(42)),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "a long default from a double and an int" should "cast to long" in {
    val sql =
      """select k,
        |  lag(l, 99, 1.5) over (order by k) as prev,
        |  lead(l, 99, 2) over (order by k) as next
        |from w
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(2L)),
      Vector(Cell.Int32(3), Cell.Int64(2L), Cell.Int64(2L)),
      Vector(Cell.Int32(4), Cell.Int64(2L), Cell.Int64(2L)),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "a double default from an int or a double" should "cast to double" in {
    val sql =
      """select k,
        |  lag(f, 99, 2) over (order by k) as prev,
        |  lead(f, 99, 1.5) over (order by k) as next
        |from w
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(2.0), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Float64(2.0), Cell.Float64(1.5)),
      Vector(Cell.Int32(3), Cell.Float64(2.0), Cell.Float64(1.5)),
      Vector(Cell.Int32(4), Cell.Float64(2.0), Cell.Float64(1.5)),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "a decimal default from a double or an int" should "round to the scale" in {
    val sql =
      """select k,
        |  lag(p, 99, 1.567) over (order by k) as prev,
        |  lead(p, 99, 2) over (order by k) as next
        |from w
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(12, 2, 157L), Cell.Decimal(12, 2, 200L)),
      Vector(Cell.Int32(2), Cell.Decimal(12, 2, 157L), Cell.Decimal(12, 2, 200L)),
      Vector(Cell.Int32(3), Cell.Decimal(12, 2, 157L), Cell.Decimal(12, 2, 200L)),
      Vector(Cell.Int32(4), Cell.Decimal(12, 2, 157L), Cell.Decimal(12, 2, 200L)),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "a boolean default from an int" should "cast to boolean" in {
    val sql =
      """select k,
        |  lag(b, 99, 1) over (order by k) as prev,
        |  lead(b, 99, 0) over (order by k) as next
        |from w
        |order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(true), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Bool(true), Cell.Bool(false)),
      Vector(Cell.Int32(4), Cell.Bool(true), Cell.Bool(false)),
    )
    agreePaths(sql, expected, tables) should include("WideWindow")
  }

  "a non-literal lag offset" should "name the node" in {
    refused(
      "select k, lag(i, k) over (order by k) as prev from w",
      "a window function",
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.strings("grp", Array("a", "a", "b", "c")),
          WideInput.nullableInts(
            "i",
            Array(10, 20, 30, 0),
            Array(true, true, true, false),
          ),
          WideInput.longs("l", Array(1000L, 2000L, 3000L, 4000L)),
          WideInput.nullableDoubles(
            "f",
            Array(1.5, 2.5, 0.0, 4.5),
            Array(true, true, false, true),
          ),
          WideInput.decimals("p", 12, 2, Array(150L, 250L, 200L, 175L)),
          WideInput.bools("b", Array(true, false, true, false)),
        ),
        1,
      ),
    )
