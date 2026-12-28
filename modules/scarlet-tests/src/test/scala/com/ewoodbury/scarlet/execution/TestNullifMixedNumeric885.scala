package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 885: `NULLIF` over mixed int, long, decimal, and double widens to a common kind
 * before the compare, as DuckDB does. Decimal-column mixes pin the widening `SqlCase.align` and
 * `SqlCoalesce.widenPair` produce; the int/long and double mixes are pinned by 839 and 878. Every
 * query runs optimize on, optimize off, and the row path, against the DuckDB oracle.
 */
class TestNullifMixedNumeric885 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "nullif of int and decimal" should "widen the int onto the decimal scale" in {
    val (rows, _) = duckPaths("select k, nullif(i, d) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(12, 2, 500L)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Decimal(12, 2, 1000L)),
      Vector(Cell.Int32(5), Cell.Null),
    )
  }

  "nullif of decimal and int" should "return the widened decimal arm" in {
    val (rows, _) = duckPaths("select k, nullif(d, i) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(12, 2, 100L)),
      Vector(Cell.Int32(2), Cell.Decimal(12, 2, 250L)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Null),
    )
  }

  "nullif of long and decimal" should "widen the long to maximum-precision decimal" in {
    val (rows, _) = duckPaths("select k, nullif(j, d) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Decimal(18, 2, 900L)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Decimal(18, 2, 1000L)),
      Vector(Cell.Int32(5), Cell.Decimal(18, 2, 400L)),
    )
  }

  "nullif of decimal and long" should "return the decimal widened to maximum precision" in {
    val (rows, _) = duckPaths("select k, nullif(d, j) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 2, 100L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 2, 250L)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Decimal(18, 2, 300L)),
    )
  }

  "nullif of decimal and double" should "widen the decimal to double" in {
    val (rows, _) = duckPaths("select k, nullif(d, x) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Float64(1.0)),
      Vector(Cell.Int32(2), Cell.Float64(2.5)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Null),
    )
  }

  "nullif of double and decimal" should "widen the decimal compare to double" in {
    val (rows, _) = duckPaths("select k, nullif(x, d) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Float64(1.5)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Float64(10.5)),
      Vector(Cell.Int32(5), Cell.Null),
    )
  }

  "nullif of int and a decimal literal" should "widen the int to the literal decimal" in {
    val (rows, _) = duckPaths("select k, nullif(i, 1.5) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(11, 1, 50L)),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Decimal(11, 1, 70L)),
      Vector(Cell.Int32(4), Cell.Decimal(11, 1, 100L)),
      Vector(Cell.Int32(5), Cell.Decimal(11, 1, 30L)),
    )
  }

  "nullif of double and a decimal literal" should "widen the literal to double" in {
    val (rows, _) = duckPaths("select k, nullif(x, 1.5) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Float64(7.0)),
      Vector(Cell.Int32(4), Cell.Float64(10.5)),
      Vector(Cell.Int32(5), Cell.Float64(3.0)),
    )
  }

  "nullif of a decimal literal and double" should "return the literal widened to double" in {
    val (rows, _) = duckPaths("select k, nullif(1.5, x) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Float64(1.5)),
      Vector(Cell.Int32(3), Cell.Float64(1.5)),
      Vector(Cell.Int32(4), Cell.Float64(1.5)),
      Vector(Cell.Int32(5), Cell.Float64(1.5)),
    )
  }

  "nullif of decimals with different scales" should "compare at the wider scale" in {
    val (rows, _) = duckPaths("select k, nullif(d, e) from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Decimal(4, 2, 700L)),
      Vector(Cell.Int32(4), Cell.Null),
      Vector(Cell.Int32(5), Cell.Null),
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5)),
          WideInput.nullableInts("i", Array(5, 0, 7, 10, 3), Array(true, false, true, true, true)),
          WideInput.nullableLongs(
            "j",
            Array(0L, 9L, 7L, 10L, 4L),
            Array(false, true, true, true, true),
          ),
          WideInput.nullableDecimals(
            "d",
            4,
            2,
            Array(100L, 250L, 700L, 0L, 300L),
            Array(true, true, true, false, true),
          ),
          WideInput.nullableDoubles(
            "x",
            Array(1.5, 0.0, 7.0, 10.5, 3.0),
            Array(true, false, true, true, true),
          ),
          WideInput.nullableDecimals(
            "e",
            6,
            3,
            Array(1000L, 2500L, 7001L, 0L, 3000L),
            Array(true, true, true, false, true),
          ),
        ),
        1,
      ),
    )
