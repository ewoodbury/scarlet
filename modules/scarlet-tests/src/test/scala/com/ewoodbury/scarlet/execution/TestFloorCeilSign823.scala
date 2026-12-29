package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `FLOOR`, `CEIL`/`CEILING`, and `SIGN`, bound as `Floor`, `Ceil`, and `Sign` nodes. Every query
 * runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB
 * oracle on the same table, including negatives, zero, and nulls in every numeric kind. Rounding
 * keeps a float or double kind and drops a decimal's scale, as DuckDB does; an int rounds as a
 * double. `SIGN` is an int32, the closest Scarlet kind to DuckDB's TINYINT.
 */
final class TestFloorCeilSign823 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4), Cell.Int32(5)),
          ),
          input(
            "i",
            ColumnKind.Int32,
            Vector(Cell.Int32(0), Cell.Int32(-3), Cell.Int32(2), Cell.Null, Cell.Int32(-1)),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(Cell.Int64(5L), Cell.Int64(-5L), Cell.Int64(0L), Cell.Int64(7L), Cell.Null),
          ),
          input(
            "d",
            ColumnKind.Decimal(4, 2),
            Vector(
              Cell.Decimal(4, 2, -150L),
              Cell.Decimal(4, 2, 0L),
              Cell.Decimal(4, 2, 250L),
              Cell.Null,
              Cell.Decimal(4, 2, -50L),
            ),
          ),
          input(
            "f",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(-2.5),
              Cell.Float64(0.0),
              Cell.Float64(1.5),
              Cell.Null,
              Cell.Float64(-0.5),
            ),
          ),
          input(
            "g",
            ColumnKind.Float32,
            Vector(
              Cell.Float32(-1.5f),
              Cell.Float32(2.5f),
              Cell.Float32(0.0f),
              Cell.Float32(3.5f),
              Cell.Null,
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "floor and ceil" should "round doubles and floats, null staying null" in {
    agree("select k, floor(f) from w order by k")
    agree("select k, ceil(f) from w order by k")
    agree("select k, ceiling(f) from w order by k")
    agree("select k, floor(g) from w order by k")
    agree("select k, ceil(g) from w order by k")
    agree("select k, ceiling(g) from w order by k")
  }

  it should "drop a decimal's scale" in {
    agree("select k, floor(d) from w order by k")
    agree("select k, ceil(d) from w order by k")
    agree("select k, ceiling(d) from w order by k")
  }

  it should "round ints as doubles" in {
    agree("select k, floor(i) from w order by k")
    agree("select k, ceil(i) from w order by k")
    agree("select k, ceiling(j) from w order by k")
    agree("select k, floor(j) from w order by k")
  }

  "sign" should "give -1, 0, or 1 for doubles, floats, decimals, and ints" in {
    agree("select k, sign(f) from w order by k")
    agree("select k, sign(g) from w order by k")
    agree("select k, sign(d) from w order by k")
    agree("select k, sign(i) from w order by k")
    agree("select k, sign(j) from w order by k")
  }

  it should "match DuckDB on literals and null literals" in {
    agree("select k, floor(2.5), ceil(-2.5), ceiling(-2.5), sign(0), sign(-3) from w order by k")
    agree("select k, floor(null), sign(null) from w order by k")
  }

  "an existing numeric function" should "still match DuckDB" in {
    agree("select k, abs(f) from w order by k")
    agree("select k, abs(i) from w order by k")
  }
