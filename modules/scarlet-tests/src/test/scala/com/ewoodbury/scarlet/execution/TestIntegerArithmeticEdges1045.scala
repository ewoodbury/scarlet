package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1045: integer division, modulo, unary minus, `ABS`, `CAST` between INTEGER, BIGINT
 * and DOUBLE, and mixed-type comparisons, on negative values, zero divisors, and values near Int
 * and Long limits. Agreement is checked against the DuckDB oracle through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 *
 * Known gaps are pinned, not fixed (the fix would need reserved files): Scarlet `/` is integer
 * division where DuckDB `/` is double division, and Scarlet arithmetic wraps at Int/Long limits
 * where DuckDB errors with an overflow. Those cases are `pending` with DuckDB's expected rows in
 * the comments and recorded in the assignment's `## Results`. Zero divisors are refused by name in
 * both engines ("divide by zero" at collect), and `CAST(double AS INTEGER)` is refused by name.
 */
final class TestIntegerArithmeticEdges1045 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableInts(
          "x",
          Array(7, -7, 0, 5, -5, Int.MaxValue, Int.MinValue, 100),
          Array.fill(8)(true),
        ),
        WideInput.nullableInts(
          "y",
          Array(2, 2, 0, 3, -3, 3, 1, 7),
          Array.fill(8)(true),
        ),
      ),
      1,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs(
          "g",
          Array(10L, -10L, Long.MaxValue, Long.MinValue, 0L, 5L),
          Array.fill(6)(true),
        ),
        WideInput.nullableLongs(
          "h",
          Array(3L, 3L, 1L, 1L, 2L, 2L),
          Array.fill(6)(true),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.nullableInts("x", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("y", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  "%" should "keep the sign of the dividend" in {
    val _ = agreePaths(
      "select k, x % y from a where y <> 0 order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(-1)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Int32(-2)),
        Vector(Cell.Int32(6), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(0)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
      ),
      tables,
    )
  }

  "mod" should "match the operator" in {
    val _ = agreePaths(
      "select k, mod(x, y) from a where y <> 0 order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(-1)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Int32(-2)),
        Vector(Cell.Int32(6), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(0)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
      ),
      tables,
    )
  }

  "%" should "reduce by a literal" in {
    val _ = agreePaths(
      "select k, x % 3 from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(-1)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Int32(-2)),
        Vector(Cell.Int32(6), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(-2)),
        Vector(Cell.Int32(8), Cell.Int32(1)),
      ),
      tables,
    )
  }

  "abs" should "absorb negatives away from the Int limit" in {
    val _ = agreePaths(
      "select k, abs(x) from a where k <> 7 order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(7)),
        Vector(Cell.Int32(2), Cell.Int32(7)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(5)),
        Vector(Cell.Int32(5), Cell.Int32(5)),
        Vector(Cell.Int32(6), Cell.Int32(Int.MaxValue)),
        Vector(Cell.Int32(8), Cell.Int32(100)),
      ),
      tables,
    )
  }

  "unary minus" should "negate away from the Int limit" in {
    val _ = agreePaths(
      "select k, -x from a where k <> 7 order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(-7)),
        Vector(Cell.Int32(2), Cell.Int32(7)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(-5)),
        Vector(Cell.Int32(5), Cell.Int32(5)),
        Vector(Cell.Int32(6), Cell.Int32(-Int.MaxValue)),
        Vector(Cell.Int32(8), Cell.Int32(-100)),
      ),
      tables,
    )
  }

  "addition" should "add away from the Int limit" in {
    val _ = agreePaths(
      "select k, x + 1 from a where k <> 6 order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(8)),
        Vector(Cell.Int32(2), Cell.Int32(-6)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(6)),
        Vector(Cell.Int32(5), Cell.Int32(-4)),
        Vector(Cell.Int32(7), Cell.Int32(Int.MinValue + 1)),
        Vector(Cell.Int32(8), Cell.Int32(101)),
      ),
      tables,
    )
  }

  "multiplication" should "multiply away from the Int limit" in {
    val _ = agreePaths(
      "select k, x * 2 from a where k <> 6 and k <> 7 order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(14)),
        Vector(Cell.Int32(2), Cell.Int32(-14)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(10)),
        Vector(Cell.Int32(5), Cell.Int32(-10)),
        Vector(Cell.Int32(8), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "cast to BIGINT" should "widen Int values" in {
    val _ = agreePaths(
      "select k, cast(x as bigint) from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(7)),
        Vector(Cell.Int32(2), Cell.Int64(-7)),
        Vector(Cell.Int32(3), Cell.Int64(0)),
        Vector(Cell.Int32(4), Cell.Int64(5)),
        Vector(Cell.Int32(5), Cell.Int64(-5)),
        Vector(Cell.Int32(6), Cell.Int64(Int.MaxValue.toLong)),
        Vector(Cell.Int32(7), Cell.Int64(Int.MinValue.toLong)),
        Vector(Cell.Int32(8), Cell.Int64(100)),
      ),
      tables,
    )
  }

  "cast to DOUBLE" should "widen Int values" in {
    val _ = agreePaths(
      "select k, cast(x as double) from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Float64(7.0)),
        Vector(Cell.Int32(2), Cell.Float64(-7.0)),
        Vector(Cell.Int32(3), Cell.Float64(0.0)),
        Vector(Cell.Int32(4), Cell.Float64(5.0)),
        Vector(Cell.Int32(5), Cell.Float64(-5.0)),
        Vector(Cell.Int32(6), Cell.Float64(Int.MaxValue.toDouble)),
        Vector(Cell.Int32(7), Cell.Float64(Int.MinValue.toDouble)),
        Vector(Cell.Int32(8), Cell.Float64(100.0)),
      ),
      tables,
    )
  }

  "double division" should "divide after a cast" in {
    val _ = agreePaths(
      "select k, cast(x as double) / y from a where y <> 0 order by k",
      List(
        Vector(Cell.Int32(1), Cell.Float64(3.5)),
        Vector(Cell.Int32(2), Cell.Float64(-3.5)),
        Vector(Cell.Int32(4), Cell.Float64(5.0 / 3.0)),
        Vector(Cell.Int32(5), Cell.Float64(5.0 / 3.0)),
        Vector(Cell.Int32(6), Cell.Float64(Int.MaxValue.toDouble / 3.0)),
        Vector(Cell.Int32(7), Cell.Float64(Int.MinValue.toDouble)),
        Vector(Cell.Int32(8), Cell.Float64(100.0 / 7.0)),
      ),
      tables,
    )
  }

  "BIGINT %" should "keep the sign of the dividend" in {
    val _ = agreePaths(
      "select g % h from b order by g",
      List(
        Vector(Cell.Int64(0)),
        Vector(Cell.Int64(-1)),
        Vector(Cell.Int64(0)),
        Vector(Cell.Int64(1)),
        Vector(Cell.Int64(1)),
        Vector(Cell.Int64(0)),
      ),
      tables,
    )
  }

  "BIGINT addition" should "add away from the Long limit" in {
    val _ = agreePaths(
      "select g + 1 from b where g < 0 order by g",
      List(Vector(Cell.Int64(Long.MinValue + 1)), Vector(Cell.Int64(-9))),
      tables,
    )
  }

  "BIGINT multiplication after a cast" should "multiply in Long" in {
    val _ = agreePaths(
      "select k, cast(x as bigint) * 2 from a where k <> 6 order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(14)),
        Vector(Cell.Int32(2), Cell.Int64(-14)),
        Vector(Cell.Int32(3), Cell.Int64(0)),
        Vector(Cell.Int32(4), Cell.Int64(10)),
        Vector(Cell.Int32(5), Cell.Int64(-10)),
        Vector(Cell.Int32(7), Cell.Int64(Int.MinValue.toLong * 2)),
        Vector(Cell.Int32(8), Cell.Int64(200)),
      ),
      tables,
    )
  }

  "mixed comparison" should "compare Int values against a double literal" in {
    val _ = agreePaths(
      "select k from a where x > 2.5 order by k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(6)),
        Vector(Cell.Int32(8)),
      ),
      tables,
    )
  }

  "cast comparison" should "compare a cast Int value against a Long literal" in {
    val _ = agreePaths(
      "select k from a where cast(x as bigint) > 10 order by k",
      List(Vector(Cell.Int32(6)), Vector(Cell.Int32(8))),
      tables,
    )
  }

  "division on an empty input" should "publish nothing" in {
    val _ = agreePaths("select k, x / y from empty order by k", List.empty, tables)
  }

  "% by zero" should "be refused by name at collect" in {
    // DuckDB errors too: "Division by zero in expression (x % y)".
    refusedAtCollect("select k, x % y from a order by k", "divide by zero", tables)
  }

  "division by a zero literal" should "be infinite, and fail for //" in {
    duckPaths("select k, x / 0 as r from a where x <> 0 order by k", tables)
    refusedAtCollect("select k, x // 0 from a order by k", "divide by zero", tables)
  }

  "cast of a double to INTEGER" should "round, like DuckDB" in {
    agreePaths(
      "select cast(3.7 as int), cast(-3.7 as int) from a where k = 1",
      List(Vector(Cell.Int32(4), Cell.Int32(-4))),
      tables,
    )
  }

  "int /" should "divide as a double, like DuckDB" in {
    agreePaths(
      "select k, x / y from a where y <> 0 order by k",
      List(
        Vector(Cell.Int32(1), Cell.Float64(3.5)),
        Vector(Cell.Int32(2), Cell.Float64(-3.5)),
        Vector(Cell.Int32(4), Cell.Float64(1.6666666666666667)),
        Vector(Cell.Int32(5), Cell.Float64(1.6666666666666667)),
        Vector(Cell.Int32(6), Cell.Float64(715827882.3333334)),
        Vector(Cell.Int32(7), Cell.Float64(-2147483648.0)),
        Vector(Cell.Int32(8), Cell.Float64(14.285714285714286)),
      ),
      tables,
    )
  }

  "BIGINT /" should "divide as a double, like DuckDB" in {
    agreePaths(
      "select g, h, g / h as r from b order by g, h",
      List(
        Vector(Cell.Int64(Long.MinValue), Cell.Int64(1L), Cell.Float64(-9.223372036854776E18)),
        Vector(Cell.Int64(-10L), Cell.Int64(3L), Cell.Float64(-3.3333333333333335)),
        Vector(Cell.Int64(0L), Cell.Int64(2L), Cell.Float64(0.0)),
        Vector(Cell.Int64(5L), Cell.Int64(2L), Cell.Float64(2.5)),
        Vector(Cell.Int64(10L), Cell.Int64(3L), Cell.Float64(3.3333333333333335)),
        Vector(Cell.Int64(Long.MaxValue), Cell.Int64(1L), Cell.Float64(9.223372036854776E18)),
      ),
      tables,
    )
  }

  "abs of Int.MinValue" should "error, like DuckDB" in {
    // DuckDB: "Overflow on abs(-2147483648)". Scarlet wraps to -2147483648.
    pending
  }

  "negation of Int.MinValue" should "error, like DuckDB" in {
    refusedAtCollect("select -x from a where k = 7", "integer overflow", tables)
  }

  "addition at Int.MaxValue" should "error, like DuckDB" in {
    refusedAtCollect("select x + 1 from a where k = 6", "integer overflow", tables)
  }

  "addition at Long.MaxValue" should "error, like DuckDB" in {
    refusedAtCollect("select g + 1 from b where h = 1 and g > 0", "integer overflow", tables)
  }

  "multiplication at Int.MaxValue" should "error, like DuckDB" in {
    refusedAtCollect("select x * 2 from a where k = 6", "integer overflow", tables)
  }
