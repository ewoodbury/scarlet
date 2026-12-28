package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `MOD(a, b)` as the function form of `%`: the same `a - (a / b) * b` binding, truncating toward
 * zero. Every query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path,
 * and the DuckDB oracle on the same table, including negatives, zero, and nulls. A zero divisor
 * fails in the division, as `%` does.
 */
final class TestModFunction825 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(5),
              Cell.Int32(6),
            ),
          ),
          input(
            "i",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(-7),
              Cell.Int32(7),
              Cell.Int32(0),
              Cell.Int32(-1),
              Cell.Null,
              Cell.Int32(10),
            ),
          ),
          input(
            "l",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(-7L),
              Cell.Int64(10L),
              Cell.Int64(0L),
              Cell.Int64(-8L),
              Cell.Int64(5L),
              Cell.Null,
            ),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(3L),
              Cell.Int64(-3L),
              Cell.Int64(2L),
              Cell.Int64(5L),
              Cell.Null,
              Cell.Int64(3L),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "mod with an int dividend and a literal divisor" should "match DuckDB" in {
    agree("select k, mod(i, 3) from w order by k")
    agree("select k, mod(i, -3) from w order by k")
    agree("select k, MOD(i, 3) from w order by k")
  }

  it should "match DuckDB for a literal pair, including a negative dividend" in {
    agree("select k, mod(-7, 3) from w order by k")
    agree("select k, mod(7, -3) from w order by k")
  }

  "mod with two long columns" should "match DuckDB, nulls and zero included" in {
    agree("select k, mod(l, j) from w order by k")
  }

  "mod by zero" should "fail in the division, as % does" in {
    val zeroed: Map[String, Dataset[Row]] =
      Map(
        "z" -> DatasetPlans.ofColumns(
          Vector(
            input("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2))),
            input("i", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Int32(20))),
            input("d", ColumnKind.Int32, Vector(Cell.Int32(0), Cell.Int32(3))),
          ),
          2,
        ),
      )
    refusedAtCollect("select k, mod(i, d) from z order by k", "divide by zero", zeroed)
  }
