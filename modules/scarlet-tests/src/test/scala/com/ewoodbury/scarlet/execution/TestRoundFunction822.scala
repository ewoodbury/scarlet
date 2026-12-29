package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `ROUND(x)` and `ROUND(x, d)`, half away from zero, through [[SqlQueryCheck.duckPaths]]: optimize
 * on and off, the row path, and the DuckDB oracle on the same table, including halves (`2.5`,
 * `-2.5`), a negative `d` rounding to tens, and nulls. Integers keep their kind; a decimal keeps
 * its precision at a scale capped by its input scale.
 */
final class TestRoundFunction822 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
              Cell.Int32(3),
              Cell.Int32(-3),
              Cell.Int32(25),
              Cell.Int32(-25),
              Cell.Int32(15),
              Cell.Null,
            ),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(25L),
              Cell.Int64(-25L),
              Cell.Int64(15L),
              Cell.Int64(-15L),
              Cell.Int64(5L),
              Cell.Null,
            ),
          ),
          input(
            "f",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(25.5),
              Cell.Float64(-25.5),
              Cell.Float64(15.0),
              Cell.Float64(-15.0),
              Cell.Float64(5.0),
              Cell.Null,
            ),
          ),
          input(
            "h",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(2.5),
              Cell.Float64(-2.5),
              Cell.Float64(1.25),
              Cell.Float64(0.125),
              Cell.Float64(-0.5),
              Cell.Null,
            ),
          ),
          input(
            "g",
            ColumnKind.Float32,
            Vector(
              Cell.Float32(2.5f),
              Cell.Float32(-2.5f),
              Cell.Float32(1.5f),
              Cell.Float32(-1.5f),
              Cell.Float32(0.5f),
              Cell.Null,
            ),
          ),
          input(
            "d",
            ColumnKind.Decimal(6, 3),
            Vector(
              Cell.Decimal(6, 3, 2500L),
              Cell.Decimal(6, 3, -2500L),
              Cell.Decimal(6, 3, 1250L),
              Cell.Decimal(6, 3, 125L),
              Cell.Decimal(6, 3, -50L),
              Cell.Null,
            ),
          ),
          input(
            "e",
            ColumnKind.Decimal(4, 2),
            Vector(
              Cell.Decimal(4, 2, 250L),
              Cell.Decimal(4, 2, -250L),
              Cell.Decimal(4, 2, 125L),
              Cell.Decimal(4, 2, 5L),
              Cell.Decimal(4, 2, -5L),
              Cell.Null,
            ),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("2.5"),
              Cell.Utf8("-2.5"),
              Cell.Utf8("1.25"),
              Cell.Utf8("0.125"),
              Cell.Utf8("-0.5"),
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

  "round" should "round a double to whole numbers, halves away from zero" in {
    agree("select k, round(f) from w order by k")
    agree("select k, round(h) from w order by k")
    agree("select k, round(g) from w order by k")
  }

  it should "round a double to two fractional digits" in {
    agree("select k, round(f, 2) from w order by k")
    agree("select k, round(h, 2) from w order by k")
    agree("select k, round(g, 2) from w order by k")
  }

  it should "round a double to tens with a negative count" in {
    agree("select k, round(f, -1) from w order by k")
    agree("select k, round(h, -1) from w order by k")
  }

  it should "keep an integer kind" in {
    agree("select k, round(i) from w order by k")
    agree("select k, round(j) from w order by k")
    agree("select k, round(i, 2) from w order by k")
    agree("select k, round(j, -1) from w order by k")
    agree("select k, round(i, -1) from w order by k")
  }

  it should "round a decimal, keeping precision at a capped scale" in {
    agree("select k, round(d, 1) from w order by k")
    agree("select k, round(d) from w order by k")
    agree("select k, round(e, 1) from w order by k")
    agree("select k, round(e) from w order by k")
    agree("select k, round(d, 2) from w order by k")
  }

  it should "refuse a non-numeric input, a non-literal count, and a bad count" in {
    refused("select k, round(s) from w", "round of", tables)
    refused("select k, round('x') from w", "not supported", tables)
    refused("select k, round(h, 'a') from w", "not supported", tables)
    refused("select k, round(h, k) from w", "not supported", tables)
    refused("select k, round(h, 19) from w", "not supported", tables)
    refused("select k, round(h, 1, 2) from w", "not supported", tables)
  }
