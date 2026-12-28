package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 824: `SQRT`, `POWER` / `POW`, `LN`, `LOG10`, and `EXP` on integer and float columns,
 * always `DOUBLE`. Finite results go through [[SqlQueryCheck.duckPaths]] against DuckDB; NaN and
 * infinity results use [[SqlQueryCheck.samePaths]] with pinned values, since the oracle compares
 * through `BigDecimal`, which cannot hold them. DuckDB returns NaN for a negative square root or
 * logarithm and a negative base to a fractional power, negative infinity for a zero logarithm, and
 * infinity for a zero base to a negative power.
 */
final class TestSqlMathFunctions824 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val doubles: Map[String, Dataset[Row]] =
    table(2)(
      WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableDoubles(
        "f",
        Array(0.0, 1.0, 2.0, 4.0, 0.5, -1.0, -4.0, 0.0),
        Array(true, true, true, true, true, true, true, false),
      ),
      WideInput.ints("i", Array(0, 1, 2, 4, 9, 16, -1, -4)),
      WideInput
        .nullableStrings("s", Array("a", "b", "c", "d", "e", "f", "g", "h"), Array.fill(8)(true)),
      WideInput.nullableDecimals(
        "d",
        10,
        2,
        Array(100L, 200L, 300L, 400L, 500L, 600L, 700L, 800L),
        Array.fill(8)(true),
      ),
    )

  private val floats: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("k", Array(1, 2, 3, 4)),
      WideInput.nullableFloats(
        "g",
        Array(4.0f, 0.25f, 2.0f, 0.0f),
        Array(true, true, true, false),
      ),
    )

  "sqrt and exp on a double column" should "match DuckDB, nulls included" in {
    duckPaths(
      "select k, sqrt(f), exp(f) from t where f >= 0 or f is null order by k",
      doubles,
    )
  }

  "ln and log10 on a double column" should "match DuckDB for positive inputs" in {
    duckPaths("select k, ln(f), log10(f) from t where f > 0 order by k", doubles)
  }

  "power and pow on a double column" should "match DuckDB, nulls included" in {
    duckPaths(
      "select k, power(f, 2), pow(f, 0.5) from t where f >= 0 or f is null order by k",
      doubles,
    )
  }

  "sqrt, power, and pow on integer columns" should "match DuckDB for non-negative inputs" in {
    duckPaths(
      "select k, sqrt(i), power(i, 2), pow(i, 3) from t where i >= 0 order by k",
      doubles,
    )
  }

  "sqrt and exp on a float32 column" should "match DuckDB, nulls included" in {
    duckPaths("select k, sqrt(g), exp(g) from t order by k", floats)
  }

  "negative inputs" should "keep the Math result, as DuckDB returns" in {
    val (columnar, _) = rows(
      "select k, sqrt(f), ln(f), log10(f) from t where f < 0 order by k",
      doubles,
      optimize = true,
    )
    val (plain, _) = rows(
      "select k, sqrt(f), ln(f), log10(f) from t where f < 0 order by k",
      doubles,
      optimize = false,
    )
    val (rowPath, _) = rows(
      "select k, sqrt(f), ln(f), log10(f) from t where f < 0 order by k",
      doubles,
      optimize = true,
      columnar = false,
    )
    sameMathRows(columnar, plain) shouldBe true
    sameMathRows(columnar, rowPath) shouldBe true
    columnar should have length 2
    columnar.foreach { row =>
      row.drop(1) should have length 3
      row.drop(1).forall(isNaN) shouldBe true
    }
    val (powers, _) = rows(
      "select k, power(i, 2), power(i, -1), pow(i, 0.5) from t where i < 0 order by k",
      doubles,
      optimize = true,
    )
    powers should have length 2
    powers.foreach {
      case Vector(Cell.Int32(7), first, second, fourth) =>
        first shouldBe Cell.Float64(1.0)
        second shouldBe Cell.Float64(-1.0)
        isNaN(fourth) shouldBe true
      case Vector(Cell.Int32(8), first, second, fourth) =>
        first shouldBe Cell.Float64(16.0)
        second shouldBe Cell.Float64(-0.25)
        isNaN(fourth) shouldBe true
      case other => fail(s"unexpected power row $other")
    }
  }

  /** Row equality that treats two NaNs as equal, unlike `==` on `Cell.Float64`. */
  private def sameMathRows(
      left: List[Vector[Cell]],
      right: List[Vector[Cell]],
  ): Boolean =
    left.size == right.size &&
      left.zip(right).forall { (l, r) =>
        l.size == r.size &&
        l.zip(r).forall {
          case (Cell.Float64(x), Cell.Float64(y)) => x == y || (x.isNaN && y.isNaN)
          case (a, b) => a == b
        }
      }

  private def isNaN(cell: Cell): Boolean = cell match
    case Cell.Float64(value) => value.isNaN
    case _ => false

  "a zero logarithm" should "be negative infinity, as DuckDB returns" in {
    val (rows, _) = samePaths("select k, ln(f), log10(f) from t where f = 0 order by k", doubles)
    rows shouldBe List(
      Vector(
        Cell.Int32(1),
        Cell.Float64(Double.NegativeInfinity),
        Cell.Float64(Double.NegativeInfinity),
      ),
    )
  }

  "sqrt of a string" should "be refused with a clear message" in {
    refused("select sqrt(s) from t", "not supported", doubles)
  }

  "sqrt and power on a decimal column" should "match DuckDB, widened to DOUBLE" in {
    duckPaths("select k, sqrt(d), power(d, 2) from t order by k", doubles)
  }

  "power with one argument" should "be refused" in {
    refused("select power(f) from t", "not supported", doubles)
  }
