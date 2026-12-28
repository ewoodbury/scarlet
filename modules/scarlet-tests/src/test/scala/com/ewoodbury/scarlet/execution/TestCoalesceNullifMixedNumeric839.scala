package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 839: `COALESCE`, `IFNULL`, and `NULLIF` widen a mixed numeric pair before the
 * same-kind check, as DuckDB does: an int beside a long becomes a long, a long beside a decimal
 * becomes a decimal at the maximum precision, and a decimal beside a double becomes a double.
 * Every query runs through [[SqlQueryCheck.duckPaths]] (optimize on and off, the row path, and the
 * DuckDB oracle); the `agreePaths` expectations pin the result kind as well as the values.
 */
final class TestCoalesceNullifMixedNumeric839 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "coalesce of a long and an int literal" should "widen to long" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(0L)),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ = agreePaths("select k, coalesce(j, 0) from t order by k", expected, tables)
  }

  "coalesce of a long and an int column" should "widen both ways to long" in {
    val byLongFirst = List(
      Vector(Cell.Int32(1), Cell.Int64(5L)),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ = agreePaths("select k, coalesce(j, i) from t order by k", byLongFirst, tables)
    val byIntFirst = List(
      Vector(Cell.Int32(1), Cell.Int64(5L)),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ = agreePaths("select k, coalesce(i, j) from t order by k", byIntFirst, tables)
  }

  "ifnull of a long and an int literal" should "widen to long" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(0L)),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ = agreePaths("select k, ifnull(j, 0) from t order by k", expected, tables)
  }

  "coalesce of three arguments" should "widen the int and long arms to long" in {
    val repeatedLong = List(
      Vector(Cell.Int32(1), Cell.Int64(0L)),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ = agreePaths("select k, coalesce(j, j, 0) from t order by k", repeatedLong, tables)
    val intFirst = List(
      Vector(Cell.Int32(1), Cell.Int64(5L)),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ = agreePaths("select k, coalesce(i, j, 0) from t order by k", intFirst, tables)
  }

  "coalesce of a NULL literal and a long" should "skip the literal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ = agreePaths("select k, coalesce(NULL, j) from t order by k", expected, tables)
  }

  "coalesce of a long and a decimal" should "widen to the maximum-precision decimal" in {
    val byLongFirst = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 2, 125L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 2, 900L)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 2, 700L)),
    )
    val _ = agreePaths("select k, coalesce(j, d) from t order by k", byLongFirst, tables)
    val byDecimalFirst = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 2, 125L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 2, 900L)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 2, 250L)),
    )
    val _ = agreePaths("select k, coalesce(d, j) from t order by k", byDecimalFirst, tables)
  }

  "coalesce of a double and a decimal literal" should "promote the decimal to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Float64(0.0)),
      Vector(Cell.Int32(3), Cell.Float64(2.5)),
    )
    val _ = agreePaths("select k, coalesce(x, 0.0) from t order by k", expected, tables)
  }

  "coalesce of a double and a decimal column" should "promote the decimal to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Float64(2.5)),
    )
    val _ = agreePaths("select k, coalesce(x, d) from t order by k", expected, tables)
  }

  "nullif of a long and an int" should "widen the compare to long" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ = agreePaths("select k, nullif(j, 0) from t order by k", expected, tables)
    val bothColumns = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Null),
    )
    val _ = agreePaths("select k, nullif(j, i) from t order by k", bothColumns, tables)
    val intFirst = List(
      Vector(Cell.Int32(1), Cell.Int64(5L)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null),
    )
    val _ = agreePaths("select k, nullif(i, j) from t order by k", intFirst, tables)
  }

  "nullif of a long and a decimal" should "widen the result to decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Decimal(18, 2, 900L)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 2, 700L)),
    )
    val _ = agreePaths("select k, nullif(j, d) from t order by k", expected, tables)
  }

  "nullif of a double and a decimal literal" should "promote the decimal to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Float64(2.5)),
    )
    val _ = agreePaths("select k, nullif(x, 0.0) from t order by k", expected, tables)
  }

  "coalesce of an int and a text literal" should "be refused" in {
    refused("select coalesce(i, 'x') from t", "not supported", tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts("i", Array(5, 0, 7), Array(true, false, true)),
          WideInput.nullableLongs("j", Array(0L, 9L, 7L), Array(false, true, true)),
          WideInput.nullableDoubles("x", Array(1.5, 0.0, 2.5), Array(true, false, true)),
          WideInput.nullableDecimals(
            "d",
            10,
            2,
            Array(125L, 0L, 250L),
            Array(true, false, true),
          ),
        ),
        1,
      ),
    )
