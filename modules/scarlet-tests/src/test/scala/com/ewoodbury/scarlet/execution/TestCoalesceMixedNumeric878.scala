package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 878: `COALESCE` and `IFNULL` widen mixed numeric pairs with a double column to
 * `Float64`, as DuckDB does: an int beside a double becomes a double, and a long beside a double
 * becomes a double. The int/long and decimal mixes are pinned by assignment 839, and a fractional
 * literal binds as a decimal, so those mixes keep the decimal kinds `SqlCase.align` and
 * `widenPair` already produce. Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on
 * and off, the row path, and the DuckDB oracle); the `agreePaths` expectations pin the result kind
 * as well as the values.
 */
final class TestCoalesceMixedNumeric878 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "coalesce of an int column and a double column" should "widen to double" in {
    val byIntFirst = List(
      Vector(Cell.Int32(1), Cell.Float64(5.0)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Float64(7.0)),
    )
    val _ = agreePaths("select k, coalesce(i, x) from t order by k", byIntFirst, tables)
    val byDoubleFirst = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Float64(2.5)),
    )
    val _ = agreePaths("select k, coalesce(x, i) from t order by k", byDoubleFirst, tables)
  }

  "coalesce of a long column and a double column" should "widen to double" in {
    val byLongFirst = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Float64(9.0)),
      Vector(Cell.Int32(3), Cell.Float64(7.0)),
    )
    val _ = agreePaths("select k, coalesce(j, x) from t order by k", byLongFirst, tables)
    val byDoubleFirst = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Float64(9.0)),
      Vector(Cell.Int32(3), Cell.Float64(2.5)),
    )
    val _ = agreePaths("select k, coalesce(x, j) from t order by k", byDoubleFirst, tables)
  }

  "ifnull of a long column and a double column" should "widen to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Float64(9.0)),
      Vector(Cell.Int32(3), Cell.Float64(7.0)),
    )
    val _ = agreePaths("select k, ifnull(j, x) from t order by k", expected, tables)
  }

  "coalesce of an int and a double literal" should "widen the int to the literal decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(11, 1, 50)),
      Vector(Cell.Int32(2), Cell.Decimal(11, 1, 15)),
      Vector(Cell.Int32(3), Cell.Decimal(11, 1, 70)),
    )
    val _ = agreePaths("select k, coalesce(i, 1.5) from t order by k", expected, tables)
    val _ = agreePaths(
      "select k, coalesce(1.5, i) from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(11, 1, 15)),
        Vector(Cell.Int32(2), Cell.Decimal(11, 1, 15)),
        Vector(Cell.Int32(3), Cell.Decimal(11, 1, 15)),
      ),
      tables,
    )
  }

  "coalesce of a long and a double literal" should "widen the long to the maximum-precision decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 1, 15)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 1, 90)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 1, 70)),
    )
    val _ = agreePaths("select k, coalesce(j, 1.5) from t order by k", expected, tables)
  }

  "ifnull of a long and a double literal" should "widen the long to the maximum-precision decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 1, 15)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 1, 90)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 1, 70)),
    )
    val _ = agreePaths("select k, ifnull(j, 1.5) from t order by k", expected, tables)
  }

  "coalesce of three arguments" should "widen int, long, and double literal arms to the maximum-precision decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 1, 50)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 1, 90)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 1, 70)),
    )
    val _ = agreePaths("select k, coalesce(i, j, 1.5) from t order by k", expected, tables)
  }

  "nullif of a long and a double literal" should "widen the compare to the maximum-precision decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Decimal(18, 1, 90)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 1, 70)),
    )
    val _ = agreePaths("select k, nullif(j, 1.5) from t order by k", expected, tables)
  }

  "nullif of a long and a double column" should "widen the compare to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Float64(9.0)),
      Vector(Cell.Int32(3), Cell.Float64(7.0)),
    )
    val _ = agreePaths("select k, nullif(j, x) from t order by k", expected, tables)
  }

  "nullif of a double column and an int column" should "widen the compare to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Float64(2.5)),
    )
    val _ = agreePaths("select k, nullif(x, i) from t order by k", expected, tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts("i", Array(5, 0, 7), Array(true, false, true)),
          WideInput.nullableLongs("j", Array(0L, 9L, 7L), Array(false, true, true)),
          WideInput.nullableDoubles("x", Array(1.5, 0.0, 2.5), Array(true, false, true)),
        ),
        1,
      ),
    )
