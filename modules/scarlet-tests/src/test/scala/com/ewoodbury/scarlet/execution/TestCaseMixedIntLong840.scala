package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 840: `CASE` arms widen a mixed numeric pair before the same-kind check, as DuckDB
 * does: an int beside a long becomes a long, and a long beside a decimal becomes a decimal at the
 * maximum precision. Every query runs through [[SqlQueryCheck.duckPaths]] (optimize on and off,
 * the row path, and the DuckDB oracle); the `agreePaths` expectations pin the result kind as well
 * as the values.
 */
final class TestCaseMixedIntLong840 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "a searched case of int and long" should "widen to long" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(5L)),
      Vector(Cell.Int32(2), Cell.Int64(9L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ =
      agreePaths("select k, case when i > 0 then i else j end from t order by k", expected, tables)
    val reversed = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ =
      agreePaths("select k, case when i > 0 then j else i end from t order by k", reversed, tables)
  }

  "a searched case of long and an int literal" should "widen to long" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Int64(0L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ =
      agreePaths("select k, case when i > 0 then j else 0 end from t order by k", expected, tables)
  }

  "a simple case of long and int" should "widen to long" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ =
      agreePaths("select k, case i when 5 then j else i end from t order by k", expected, tables)
  }

  "a searched case without else" should "yield null when no arm matches" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
    )
    val _ = agreePaths("select k, case when i > 0 then j end from t order by k", expected, tables)
  }

  "a searched case of long and decimal" should "widen to the maximum-precision decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Decimal(18, 2, 700L)),
    )
    val _ =
      agreePaths("select k, case when i > 0 then j else d end from t order by k", expected, tables)
    val byDecimalFirst = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 2, 125L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 2, 900L)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 2, 250L)),
    )
    val _ = agreePaths(
      "select k, case when i > 0 then d else j end from t order by k",
      byDecimalFirst,
      tables,
    )
  }

  "a three-arm case of int, long and decimal" should "widen every arm to decimal" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 2, 500L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 2, 900L)),
      Vector(Cell.Int32(3), Cell.Decimal(18, 2, 700L)),
    )
    val _ =
      agreePaths(
        "select k, case when i > 0 then i when j > 0 then j else d end from t order by k",
        expected,
        tables,
      )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts("i", Array(5, 0, 7), Array(true, false, true)),
          WideInput.nullableLongs("j", Array(0L, 9L, 7L), Array(false, true, true)),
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
