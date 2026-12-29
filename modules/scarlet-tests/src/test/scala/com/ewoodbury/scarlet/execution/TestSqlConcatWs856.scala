package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 856: `CONCAT_WS` accepts float, double, date, timestamp, and time values (cast to
 * text as a varchar cast does). Value-kind queries run through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle on the
 * same table. A separator-only call is refused, as DuckDB refuses it (assignment 883).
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
      "v" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector.tabulate(14)(i => Cell.Int32(i + 1)),
          ),
          input(
            "fd",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(10000000.0),
              Cell.Float64(0.0001),
              Cell.Float64(-0.0),
              Cell.Float64(Double.NaN),
              Cell.Float64(1e20),
              Cell.Float64(1e-5),
              Cell.Float64(1e15),
              Cell.Float64(1e16),
              Cell.Float64(0.1),
              Cell.Float64(3.141592653589793),
              Cell.Float64(5e-324),
              Cell.Float64(1.7976931348623157e308),
              Cell.Float64(Double.PositiveInfinity),
              Cell.Float64(Double.NegativeInfinity),
            ),
          ),
          input(
            "ff",
            ColumnKind.Float32,
            Vector(
              Cell.Float32(10000000.0f),
              Cell.Float32(0.0001f),
              Cell.Float32(-0.0f),
              Cell.Float32(Float.NaN),
              Cell.Float32(1e20f),
              Cell.Float32(1e-5f),
              Cell.Float32(1e15f),
              Cell.Float32(1e16f),
              Cell.Float32(0.1f),
              Cell.Float32(3.1415927f),
              Cell.Float32(1.4e-45f),
              Cell.Float32(3.4028235e38f),
              Cell.Float32(Float.PositiveInfinity),
              Cell.Float32(Float.NegativeInfinity),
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

  it should "format float and double values as DuckDB does, not Java toString" in {
    agree("select k, concat_ws('-', fd) from v order by k")
    agree("select k, concat_ws('-', ff) from v order by k")
    agree("select k, concat_ws('-', fd, ff) from v order by k")
    agree("select k, concat_ws('-', ff, fd) from v order by k")
  }

  it should "skip null values among the new kinds" in {
    agree("select k, concat_ws('-', s, null, f64) from w order by k")
    agree("select k, concat_ws('-', null, null, f64) from w order by k")
    agree("select k, concat_ws('-', ts, null, tm) from w order by k")
  }

  "a separator-only concat_ws" should "be refused, as DuckDB refuses it" in {
    refused("select k, concat_ws(',') from w order by k", "not supported", tables)
    refused("select k, concat_ws(sep) from w order by k", "not supported", tables)
    refused("select k, concat_ws(NULL) from w order by k", "not supported", tables)
  }
