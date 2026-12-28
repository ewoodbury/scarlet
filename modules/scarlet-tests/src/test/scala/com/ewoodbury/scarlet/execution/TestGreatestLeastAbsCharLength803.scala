package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `GREATEST`, `LEAST`, `ABS`, and `CHAR_LENGTH`, lowered onto `CASE`, `Compare`, `Sub`, and `Len`.
 * Every query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the
 * DuckDB oracle on the same table, including nulls, zeros, an empty string, and a negative value
 * in every numeric kind. `GREATEST` and `LEAST` ignore a null argument and return null only when
 * every argument is null.
 */
final class TestGreatestLeastAbsCharLength803 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
            ColumnKind.Float64,
            Vector(
              Cell.Float64(-1.5),
              Cell.Float64(2.5),
              Cell.Float64(0.0),
              Cell.Float64(3.5),
              Cell.Null,
            ),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("Apple"),
              Cell.Utf8(""),
              Cell.Null,
              Cell.Utf8("banana"),
              Cell.Utf8("a"),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "greatest and least" should "ignore a null int argument and take a literal" in {
    agree("select k, greatest(i, 0) from w order by k")
    agree("select k, least(i, 0) from w order by k")
    agree("select k, greatest(i, null) from w order by k")
    agree("select k, least(i, null) from w order by k")
  }

  it should "take three arguments" in {
    agree("select k, greatest(i, 1, 2) from w order by k")
    agree("select k, least(i, 1, 2) from w order by k")
  }

  it should "compare longs, decimals, doubles, and strings" in {
    agree("select k, greatest(j, 0) from w order by k")
    agree("select k, least(j, 10) from w order by k")
    agree("select k, greatest(d, 0) from w order by k")
    agree("select k, greatest(f, g) from w order by k")
    agree("select k, least(f, g) from w order by k")
    agree("select k, greatest(s, 'b') from w order by k")
    agree("select k, least(s, 'b') from w order by k")
    agree("select k, greatest(s, 'b', 'c') from w order by k")
  }

  "abs" should "take the absolute value of int, long, decimal, and double, null staying null" in {
    agree("select k, abs(i) from w order by k")
    agree("select k, abs(j) from w order by k")
    agree("select k, abs(d) from w order by k")
    agree("select k, abs(f) from w order by k")
  }

  "char_length" should "match length, including empty and null" in {
    agree("select k, char_length(s) from w order by k")
    agree("select k, char_length('Apple') from w order by k")
    agree("select k, length(s) from w order by k")
  }

  "an existing text function" should "still match DuckDB" in {
    agree("select k, left(s, 2) from w order by k")
    agree("select k, upper(s) from w order by k")
  }
