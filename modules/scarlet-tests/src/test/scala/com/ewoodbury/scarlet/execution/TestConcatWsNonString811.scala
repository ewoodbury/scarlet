package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `CONCAT_WS` over int, long, decimal, and bool values. Every query runs through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle on the
 * same table, including nulls, an empty string, and `Éclair`. Non-string values are cast to text
 * as a varchar cast does; a float value and a non-string separator stay refused.
 */
final class TestConcatWsNonString811 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
              Cell.Int32(7),
            ),
          ),
          input(
            "i",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(3),
              Cell.Null,
              Cell.Int32(-2),
              Cell.Int32(42),
              Cell.Int32(0),
              Cell.Int32(7),
              Cell.Int32(-5),
            ),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(10L),
              Cell.Int64(-20L),
              Cell.Int64(0L),
              Cell.Int64(7L),
              Cell.Int64(99L),
              Cell.Int64(-1L),
              Cell.Int64(1234567890123L),
            ),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("Apple"),
              Cell.Utf8("banana"),
              Cell.Utf8(""),
              Cell.Utf8("pad "),
              Cell.Utf8("Éclair"),
              Cell.Null,
              Cell.Utf8("apple"),
            ),
          ),
          input(
            "d",
            ColumnKind.Decimal(6, 2),
            Vector(
              Cell.Decimal(6, 2, 150L),
              Cell.Null,
              Cell.Decimal(6, 2, -250L),
              Cell.Decimal(6, 2, 0L),
              Cell.Decimal(6, 2, 1250L),
              Cell.Decimal(6, 2, -50L),
              Cell.Decimal(6, 2, 999L),
            ),
          ),
          input(
            "f",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(1.5),
              Cell.Null,
              Cell.Float64(0.0),
              Cell.Float64(-1.5),
              Cell.Float64(2.5),
              Cell.Float64(3.5),
              Cell.Null,
            ),
          ),
          input(
            "b",
            ColumnKind.Bool,
            Vector(
              Cell.Bool(true),
              Cell.Bool(false),
              Cell.Null,
              Cell.Bool(true),
              Cell.Bool(false),
              Cell.Bool(true),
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

  "concat_ws" should "cast int, long, decimal, and bool values to text" in {
    agree("select k, concat_ws('-', s, i) from w order by k")
    agree("select k, concat_ws('-', i, j) from w order by k")
    agree("select k, concat_ws('-', s, d) from w order by k")
    agree("select k, concat_ws('-', s, b) from w order by k")
    agree("select k, concat_ws('-', d, b, i) from w order by k")
    agree("select k, concat_ws('-', i) from w order by k")
  }

  it should "still skip null values and keep an empty string" in {
    agree("select k, concat_ws('-', s, null, i) from w order by k")
    agree("select k, concat_ws('-', s, s) from w order by k")
    agree("select k, concat_ws('-', null, null) from w order by k")
  }

  it should "keep a null separator as a null result" in {
    agree("select k, concat_ws(null, s, i) from w order by k")
  }

  "a float value" should "stay refused naming the kind" in {
    refusedAtCollect(
      "select k, concat_ws('-', s, f) from w order by k",
      "concat_ws of Float64 is not supported",
      tables,
    )
  }

  "a non-string separator" should "stay refused naming the kind" in {
    refusedAtCollect(
      "select k, concat_ws(i, s) from w order by k",
      "concat_ws of Int32 is not supported",
      tables,
    )
  }

  "an existing text string call" should "still match DuckDB" in {
    agree("select k, concat_ws('-', s) from w order by k")
    agree("select k, concat_ws(',', 'a', 'b') from w order by k")
  }
