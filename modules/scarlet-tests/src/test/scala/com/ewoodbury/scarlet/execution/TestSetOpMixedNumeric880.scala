package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 880: set-operation arms mixing int, long, and decimal widen to a common kind before
 * the operation, as DuckDB does. Int beside long becomes Int64; an int beside a decimal becomes
 * that decimal's kind widened to hold the int; two decimals take the wider scale. Every query runs
 * optimize on, optimize off, and the row path, against the DuckDB oracle.
 */
class TestSetOpMixedNumeric880 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "union all of int and long" should "widen the int arm to Int64" in {
    val (rows, _) = duckPaths("select v from small union all select v from big order by v", input)
    rows shouldBe List(
      Vector(Cell.Int64(1)),
      Vector(Cell.Int64(2)),
      Vector(Cell.Int64(3)),
      Vector(Cell.Int64(4)),
      Vector(Cell.Int64(5)),
      Vector(Cell.Int64(6)),
    )
  }

  "union of int and long" should "dedupe across kinds" in {
    val (rows, _) = duckPaths("select v from small union select v from overlap order by v", input)
    rows shouldBe List(
      Vector(Cell.Int64(1)),
      Vector(Cell.Int64(2)),
      Vector(Cell.Int64(3)),
      Vector(Cell.Int64(4)),
    )
  }

  "except of int and long" should "widen before subtracting" in {
    val (rows, _) = duckPaths("select v from small except select v from overlap order by v", input)
    rows shouldBe List(Vector(Cell.Int64(1)), Vector(Cell.Int64(3)))
  }

  "intersect of int and long" should "widen before intersecting" in {
    val (rows, _) =
      duckPaths("select v from small intersect select v from overlap order by v", input)
    rows shouldBe List(Vector(Cell.Int64(2)))
  }

  "union all of long and decimal" should "widen the long arm to the decimal kind" in {
    val (rows, _) = duckPaths(
      "select v from big union all select v from money order by v",
      input,
    )
    rows shouldBe List(
      Vector(Cell.Decimal(18, 2, 50L)),
      Vector(Cell.Decimal(18, 2, 100L)),
      Vector(Cell.Decimal(18, 2, 250L)),
      Vector(Cell.Decimal(18, 2, 400L)),
      Vector(Cell.Decimal(18, 2, 500L)),
      Vector(Cell.Decimal(18, 2, 600L)),
    )
  }

  "union all of int and decimal" should "widen the int arm to the decimal kind" in {
    val (rows, _) =
      duckPaths("select v from small union all select v from money order by v", input)
    rows shouldBe List(
      Vector(Cell.Decimal(12, 2, 50L)),
      Vector(Cell.Decimal(12, 2, 100L)),
      Vector(Cell.Decimal(12, 2, 100L)),
      Vector(Cell.Decimal(12, 2, 200L)),
      Vector(Cell.Decimal(12, 2, 250L)),
      Vector(Cell.Decimal(12, 2, 300L)),
    )
  }

  "union all of decimals with different scales" should "take the wider scale" in {
    val (rows, _) = duckPaths(
      "select v from money union all select v from money3 order by v",
      input,
    )
    rows shouldBe List(
      Vector(Cell.Decimal(7, 3, 500L)),
      Vector(Cell.Decimal(7, 3, 1000L)),
      Vector(Cell.Decimal(7, 3, 1234L)),
      Vector(Cell.Decimal(7, 3, 2500L)),
      Vector(Cell.Decimal(7, 3, 2500L)),
    )
  }

  "intersect of decimals with different scales" should "widen before intersecting" in {
    val (rows, _) =
      duckPaths("select v from money intersect select v from money3 order by v", input)
    rows shouldBe List(Vector(Cell.Decimal(7, 3, 2500L)))
  }

  "union of nullable int and long" should "keep one null" in {
    val (rows, _) = duckPaths(
      "select v from maybe_small union select v from maybe_big order by v",
      input,
    )
    rows shouldBe List(Vector(Cell.Int64(1)), Vector(Cell.Int64(2)), Vector(Cell.Null))
  }

  "union all of float and int" should "widen to Float64" in {
    agreePaths(
      "select v from small union all select v from floats order by v",
      List(
        Vector(Cell.Float64(1.0)),
        Vector(Cell.Float64(1.0)),
        Vector(Cell.Float64(2.0)),
        Vector(Cell.Float64(2.0)),
        Vector(Cell.Float64(3.0)),
      ),
      input,
    )
  }

  private def input: Map[String, Dataset[Row]] =
    Map(
      "small" -> DatasetPlans.ofColumns(Vector(WideInput.ints("v", Array(1, 2, 3))), 1),
      "big" -> DatasetPlans.ofColumns(Vector(WideInput.longs("v", Array(4L, 5L, 6L))), 1),
      "overlap" -> DatasetPlans.ofColumns(Vector(WideInput.longs("v", Array(2L, 4L))), 1),
      "money" -> DatasetPlans.ofColumns(
        Vector(WideInput.decimals("v", 4, 2, Array(100L, 250L, 50L))),
        1,
      ),
      "money3" -> DatasetPlans.ofColumns(
        Vector(WideInput.decimals("v", 6, 3, Array(1234L, 2500L))),
        1,
      ),
      "maybe_small" -> DatasetPlans.ofColumns(
        Vector(WideInput.nullableInts("v", Array(1, 0), Array(true, false))),
        1,
      ),
      "maybe_big" -> DatasetPlans.ofColumns(
        Vector(WideInput.nullableLongs("v", Array(2L, 0L), Array(true, false))),
        1,
      ),
      "floats" -> DatasetPlans.ofColumns(
        Vector(WideInput.doubles("v", Array(1.0, 2.0))),
        1,
      ),
    )
