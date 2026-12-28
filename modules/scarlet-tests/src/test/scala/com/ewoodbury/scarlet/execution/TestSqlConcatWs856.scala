package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 856: `CONCAT_WS` accepts float, double, date, timestamp, and time values (cast to
 * text as a varchar cast does) and one-argument calls. Value-kind queries run through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle on the
 * same table. DuckDB itself rejects a separator-only call, so those are pinned scarlet-only with
 * [[SqlQueryCheck.samePaths]] instead.
 */
final class TestSqlConcatWs856 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4)),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(Cell.Utf8("Apple"), Cell.Utf8("banana"), Cell.Null, Cell.Utf8("")),
          ),
          input(
            "sep",
            ColumnKind.Utf8,
            Vector(Cell.Utf8(","), Cell.Null, Cell.Utf8(";"), Cell.Utf8(",")),
          ),
          input(
            "f32",
            ColumnKind.Float32,
            Vector(
              Cell.Float32(1.5f),
              Cell.Float32(2.5f),
              Cell.Float32(0.0f),
              Cell.Float32(-1.25f),
            ),
          ),
          input(
            "f64",
            ColumnKind.Float64,
            Vector(Cell.Float64(1.5), Cell.Float64(-2.25), Cell.Null, Cell.Float64(0.0)),
          ),
          input(
            "d",
            ColumnKind.Date,
            Vector(Cell.Date(18263), Cell.Date(-1), Cell.Date(0), Cell.Date(18262)),
          ),
          input(
            "ts",
            ColumnKind.Timestamp,
            Vector(
              Cell.Timestamp(0L),
              Cell.Timestamp(1500000L),
              Cell.Timestamp(3723000000L),
              Cell.Null,
            ),
          ),
          input(
            "tm",
            ColumnKind.Time,
            Vector(
              Cell.Time(0L),
              Cell.Time(3723000000L),
              Cell.Time(86399999999L),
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

  "concat_ws" should "cast float and double values to text" in {
    agree("select k, concat_ws('-', s, f32) from w order by k")
    agree("select k, concat_ws('-', s, f64) from w order by k")
    agree("select k, concat_ws('-', f32, f64) from w order by k")
  }

  it should "cast date, timestamp, and time values to text" in {
    agree("select k, concat_ws('-', s, d) from w order by k")
    agree("select k, concat_ws('-', ts, tm) from w order by k")
    agree("select k, concat_ws('-', d, ts, tm) from w order by k")
  }

  it should "skip null values among the new kinds" in {
    agree("select k, concat_ws('-', s, null, f64) from w order by k")
    agree("select k, concat_ws('-', null, null, f64) from w order by k")
    agree("select k, concat_ws('-', ts, null, tm) from w order by k")
  }

  "a separator-only concat_ws" should "return an empty string, or null for a null separator" in {
    val empty = List(
      Vector(Cell.Int32(1), Cell.Utf8("")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Utf8("")),
      Vector(Cell.Int32(4), Cell.Utf8("")),
    )
    samePaths("select k, concat_ws(',') from w order by k", tables)._1 shouldBe empty
    samePaths("select k, concat_ws(sep) from w order by k", tables)._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("")),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Utf8("")),
      Vector(Cell.Int32(4), Cell.Utf8("")),
    )
    samePaths("select k, concat_ws(NULL) from w order by k", tables)._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(2), Cell.Null),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Null),
    )
  }
