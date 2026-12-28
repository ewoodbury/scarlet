package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 861: `LOG(x)` (base 10), `LOG(base, x)`, `LOG2`, `CBRT`, and `PI()`, always `DOUBLE`.
 * Exact powers go through [[SqlQueryCheck.duckPaths]] against DuckDB; general inputs use
 * [[SqlQueryCheck.samePaths]], since Java `Math` and DuckDB differ by one unit in the last place
 * on some transcendental results. NaN and infinity results are pinned by hand, as in assignment
 * 824: DuckDB returns NaN for a negative logarithm and negative infinity for a zero logarithm.
 */
final class TestSqlLogCbrtPi861 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val doubles: Map[String, Dataset[Row]] =
    table(2)(
      WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9)),
      WideInput.nullableDoubles(
        "f",
        Array(1.0, 10.0, 100.0, 2.0, 8.0, 64.0, -1.0, -8.0, 0.0),
        Array.fill(9)(true),
      ),
      WideInput.ints("i", Array(1, 10, 100, 2, 8, 64, -1, -8, 0)),
      WideInput.nullableStrings(
        "s",
        Array("a", "b", "c", "d", "e", "f", "g", "h", "j"),
        Array.fill(9)(true),
      ),
    )

  private val floats: Map[String, Dataset[Row]] =
    table(1)(
      WideInput.ints("k", Array(1, 2, 3, 4, 5)),
      WideInput.nullableFloats(
        "g",
        Array(1.0f, 2.0f, 8.0f, 10.0f, 100.0f),
        Array(true, true, true, true, false),
      ),
    )

  "log on a double column" should "match DuckDB on powers of ten" in {
    duckPaths(
      "select k, log(f), log10(f) from t where f in (1.0, 10.0, 100.0) order by k",
      doubles,
    )
  }

  "log2 on a double column" should "match DuckDB on powers of two" in {
    duckPaths("select k, log2(f) from t where f in (1.0, 2.0, 8.0) order by k", doubles)
  }

  "cbrt on double and integer columns" should "match DuckDB on perfect cubes" in {
    duckPaths("select k, cbrt(f), cbrt(i) from t where f in (1.0, 8.0, 64.0) order by k", doubles)
  }

  "two-argument log" should "match DuckDB on powers of the base" in {
    duckPaths(
      "select k, log(2, f), log(2, i) from t where f in (1.0, 2.0, 8.0) and i in (1, 2, 8) order by k",
      doubles,
    )
    duckPaths(
      "select k, log(10, f) from t where f in (1.0, 10.0, 100.0) order by k",
      doubles,
    )
  }

  "log, log2, and cbrt on a float32 column" should "match DuckDB on exact powers" in {
    duckPaths("select k, log(g) from t where g in (1.0, 10.0, 100.0) order by k", floats)
    duckPaths("select k, log2(g) from t where g in (1.0, 2.0, 8.0) order by k", floats)
    duckPaths("select k, cbrt(g) from t where g in (1.0, 8.0) order by k", floats)
  }

  "a null input" should "stay null on every path" in {
    val (rows, _) = duckPaths("select k, log(g), log2(g), cbrt(g) from t where k = 5", floats)
    rows shouldBe List(Vector(Cell.Int32(5), Cell.Null, Cell.Null, Cell.Null))
  }

  "log, log2, and cbrt on general positive inputs" should "agree on every path" in {
    val (rows, _) = samePaths(
      "select k, log(f), log2(f), cbrt(f), cbrt(i) from t where f > 0 order by k",
      doubles,
    )
    rows should have length 6
    rows.foreach { row =>
      row.drop(1).forall {
        case Cell.Float64(value) => value.isFinite
        case _ => false
      } shouldBe true
    }
  }

  "pi()" should "be the double constant, on every path" in {
    val (rows, _) = duckPaths("select k, pi() from t order by k", doubles)
    rows should have length 9
    rows.foreach {
      case Vector(_, value) => value shouldBe Cell.Float64(Math.PI)
      case other => fail(s"unexpected pi row $other")
    }
  }

  "negative inputs" should "keep the Math result, as DuckDB returns" in {
    val sql = "select k, log(f), log2(f) from t where f < 0 order by k"
    val (columnar, _) = rows(sql, doubles, optimize = true)
    val (plain, _) = rows(sql, doubles, optimize = false)
    val (rowPath, _) = rows(sql, doubles, optimize = true, columnar = false)
    sameMathRows(columnar, plain) shouldBe true
    sameMathRows(columnar, rowPath) shouldBe true
    columnar should have length 2
    columnar.foreach { row =>
      row.drop(1).forall(isNaN) shouldBe true
    }
    val (cbrts, _) = samePaths("select k, cbrt(f), cbrt(i) from t where f < 0 order by k", doubles)
    cbrts shouldBe List(
      Vector(Cell.Int32(7), Cell.Float64(-1.0), Cell.Float64(-1.0)),
      Vector(Cell.Int32(8), Cell.Float64(-2.0), Cell.Float64(-2.0)),
    )
  }

  "a zero logarithm" should "be negative infinity, as DuckDB returns" in {
    val (rows, _) = samePaths(
      "select k, log(f), log2(f), log(2, f) from t where f = 0 order by k",
      doubles,
    )
    rows shouldBe List(
      Vector(
        Cell.Int32(9),
        Cell.Float64(Double.NegativeInfinity),
        Cell.Float64(Double.NegativeInfinity),
        Cell.Float64(Double.NegativeInfinity),
      ),
    )
  }

  "log of a string" should "be refused with a clear message" in {
    refused("select log(s) from t", "not supported", doubles)
  }

  "pi with an argument" should "be refused" in {
    refused("select pi(1) from t", "not supported", doubles)
  }

  "log with three arguments" should "be refused" in {
    refused("select log(2, 3, 4) from t", "not supported", doubles)
  }

  /** Row equality that treats two NaNs as equal, unlike `==` on `Cell.Float64`. */
  private def sameMathRows(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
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
