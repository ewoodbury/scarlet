package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Unary minus and plus bind a non-literal operand: `-x` lowers to `0 - x`, `+x` returns the
 * operand. Literal signs keep their existing lowering. Results match DuckDB on both paths.
 */
class TestUnarySignExpression793 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7)),
          WideInput.ints("i", Array(-5, -1, 2, 1, -2, 3, 1)),
        ),
        1,
      ),
      "nums" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts("n", Array(4, 0, 7), Array(true, false, true)),
        ),
        1,
      ),
      "frac" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.doubles("f", Array(1.5, -2.25, 3.0)),
        ),
        1,
      ),
    )

  it should "negate a column" in {
    agreePaths(
      "select k, -i from w order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(5)),
        Vector(Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(3), Cell.Int32(-2)),
        Vector(Cell.Int32(4), Cell.Int32(-1)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(6), Cell.Int32(-3)),
        Vector(Cell.Int32(7), Cell.Int32(-1)),
      ),
      tables,
    )
  }

  it should "keep a column under unary plus" in {
    agreePaths(
      "select k, +i from w order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(-5)),
        Vector(Cell.Int32(2), Cell.Int32(-1)),
        Vector(Cell.Int32(3), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(-2)),
        Vector(Cell.Int32(6), Cell.Int32(3)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
      ),
      tables,
    )
  }

  it should "negate a double column" in {
    agreePaths(
      "select k, -f from frac order by k",
      List(
        Vector(Cell.Int32(1), Cell.Float64(-1.5)),
        Vector(Cell.Int32(2), Cell.Float64(2.25)),
        Vector(Cell.Int32(3), Cell.Float64(-3.0)),
      ),
      tables,
    )
  }

  it should "negate a parenthesed expression" in {
    agreePaths(
      "select k, -(i + 1) from w order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(4)),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(-3)),
        Vector(Cell.Int32(4), Cell.Int32(-2)),
        Vector(Cell.Int32(5), Cell.Int32(1)),
        Vector(Cell.Int32(6), Cell.Int32(-4)),
        Vector(Cell.Int32(7), Cell.Int32(-2)),
      ),
      tables,
    )
  }

  it should "negate in a where clause" in {
    agreePaths(
      "select k from w where -i > 0 order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(5))),
      tables,
    )
  }

  it should "negate in an order by" in {
    agreePaths(
      "select k, i from w order by -i, k",
      List(
        Vector(Cell.Int32(6), Cell.Int32(3)),
        Vector(Cell.Int32(3), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(-1)),
        Vector(Cell.Int32(5), Cell.Int32(-2)),
        Vector(Cell.Int32(1), Cell.Int32(-5)),
      ),
      tables,
    )
  }

  it should "keep a null negated as null" in {
    agreePaths(
      "select k, -n from nums order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(-4)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(-7)),
      ),
      tables,
    )
  }

  it should "keep a negated negative literal" in {
    agreePaths(
      "select k, -(-2) as two from w order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(6), Cell.Int32(2)),
        Vector(Cell.Int32(7), Cell.Int32(2)),
      ),
      tables,
    )
  }
