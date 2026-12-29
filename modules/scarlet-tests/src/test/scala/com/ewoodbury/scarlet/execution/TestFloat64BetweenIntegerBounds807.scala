package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Integer bounds on a `Float64` `BETWEEN`: the bound literals take the column kind, so the compare
 * stays a `Float64` compare. Fractional bounds take the computed path and decimal and integer
 * `BETWEEN` keep their existing paths. A null `f` matches neither side. Every query runs through
 * [[SqlQueryCheck.agreePaths]]: optimize on and off, the row path, and DuckDB.
 */
class TestFloat64BetweenIntegerBounds807 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  // k:      1     2     3     4     5     6      7      8
  // f:    0.0  -1.0   3.0   2.0   2.5   1.5  -2.5  null
  private val w: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableDoubles(
            "f",
            Array(0.0, -1.0, 3.0, 2.0, 2.5, 1.5, -2.5, 0.0),
            Array(true, true, true, true, true, true, true, false),
          ),
          WideInput.ints("i", Array(0, 1, 2, 3, 4, 5, 6, 7)),
          WideInput.nullableDecimals(
            "d",
            4,
            2,
            Array(0L, 100L, 300L, 250L, 350L, 150L, 50L, 0L),
            Array(true, true, true, true, true, true, true, false),
          ),
        ),
        2,
      ),
    )

  private def ks(values: Int*): List[Vector[Cell]] =
    values.toList.map(k => Vector(Cell.Int32(k)))

  it should "accept integer bounds on a Float64 column" in {
    agreePaths("select k from w where f between 0 and 2 order by k", ks(1, 4, 6), w)
  }

  it should "accept a negative integer bound" in {
    agreePaths("select k from w where f between -3 and 2 order by k", ks(1, 2, 4, 6, 7), w)
  }

  it should "accept a signed positive integer bound" in {
    agreePaths("select k from w where f between +1 and +2 order by k", ks(4, 6), w)
  }

  it should "accept NOT BETWEEN on a Float64 column" in {
    agreePaths("select k from w where f not between 0 and 2 order by k", ks(2, 3, 5, 7), w)
    agreePaths(
      "select k from w where not (f between -3 and 2) order by k",
      ks(3, 5),
      w,
    )
  }

  it should "keep Float64 BETWEEN under OR" in {
    agreePaths(
      "select k from w where f between 1 and 4 or k = 2 order by k",
      ks(2, 3, 4, 5, 6),
      w,
    )
  }

  it should "keep fractional bounds on a Float64 column" in {
    agreePaths("select k from w where f between 0.5 and 2.5 order by k", ks(4, 5, 6), w)
    agreePaths("select k from w where f between -2.5 and 0.5 order by k", ks(1, 2, 7), w)
  }

  it should "return no rows for an empty Float64 range" in {
    agreePaths("select k from w where f between 10 and 20 order by k", List.empty, w)
  }

  it should "bind Float64 BETWEEN in a case" in {
    agreePaths(
      """select k, case when f between 0 and 2 then 1 else 0 end as hit
        |from w order by k""".stripMargin,
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(0)),
        Vector(Cell.Int32(6), Cell.Int32(1)),
        Vector(Cell.Int32(7), Cell.Int32(0)),
        Vector(Cell.Int32(8), Cell.Int32(0)),
      ),
      w,
    )
  }

  it should "keep integer and decimal BETWEEN as today" in {
    agreePaths("select k from w where i between 1 and 3 order by k", ks(2, 3, 4), w)
    agreePaths("select k from w where i not between 1 and 3 order by k", ks(1, 5, 6, 7, 8), w)
    agreePaths("select k from w where d between 1 and 3 order by k", ks(2, 3, 4, 6), w)
    agreePaths("select k from w where d not between 1 and 3 order by k", ks(1, 5, 7), w)
  }
