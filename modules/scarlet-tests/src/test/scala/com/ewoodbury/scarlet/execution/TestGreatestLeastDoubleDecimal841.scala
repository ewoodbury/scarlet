package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 841: `GREATEST` and `LEAST` widen a decimal beside a float to double, and an int
 * beside a float to double, as DuckDB does. Every query runs through [[SqlQueryCheck.duckPaths]]
 * (optimize on and off, the row path, and the DuckDB oracle); the `agreePaths` expectations pin
 * the result kind as well as the values.
 */
final class TestGreatestLeastDoubleDecimal841 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "greatest and least of a double and a decimal literal" should "widen to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Float64(1.0)),
      Vector(Cell.Int32(2), Cell.Float64(1.0), Cell.Float64(1.0)),
      Vector(Cell.Int32(3), Cell.Float64(2.5), Cell.Float64(1.0)),
    )
    val _ =
      agreePaths("select k, greatest(x, 1.0), least(x, 1.0) from t order by k", expected, tables)
  }

  "greatest and least of a double and a decimal column" should "widen to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Float64(1.25)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Float64(2.5), Cell.Float64(2.5)),
    )
    val _ = agreePaths("select k, greatest(x, d), least(x, d) from t order by k", expected, tables)
  }

  "greatest and least of a double and an int literal" should "widen to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Float64(1.0)),
      Vector(Cell.Int32(2), Cell.Float64(1.0), Cell.Float64(1.0)),
      Vector(Cell.Int32(3), Cell.Float64(2.5), Cell.Float64(1.0)),
    )
    val _ = agreePaths("select k, greatest(x, 1), least(x, 1) from t order by k", expected, tables)
  }

  "greatest of a long and a decimal literal" should "widen to decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 1, 15L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 1, 90L)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 1, 70L)),
    )
    val _ = agreePaths("select k, greatest(j, 1.5) from t order by k", expected, tables)
  }

  "greatest of three arguments" should "fold pairwise to double" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Float64(1.0)),
      Vector(Cell.Int32(3), Cell.Float64(2.5)),
    )
    val _ = agreePaths("select k, greatest(x, d, 1.0) from t order by k", expected, tables)
    val leastExpected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.0)),
      Vector(Cell.Int32(2), Cell.Float64(1.0)),
      Vector(Cell.Int32(3), Cell.Float64(1.0)),
    )
    val _ = agreePaths("select k, least(x, d, 1.0) from t order by k", leastExpected, tables)
  }

  "greatest and least of a double and a long" should "ignore a null argument" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Float64(1.5), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Float64(9.0), Cell.Float64(9.0)),
      Vector(Cell.Int32(3), Cell.Float64(7.0), Cell.Float64(2.5)),
    )
    val _ = agreePaths("select k, greatest(x, j), least(x, j) from t order by k", expected, tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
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
