package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `TRUNC(x)` and `TRUNC(x, d)`, truncating toward zero. Every query runs through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle on the
 * same table, including nulls. Ints keep their kind, floats keep theirs, and a decimal keeps its
 * precision, with its scale cut to the places asked for.
 */
final class TestTruncFunction860 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
              Cell.Int32(57),
              Cell.Int32(-57),
              Cell.Int32(5),
              Cell.Int32(579),
              Cell.Null,
              Cell.Int32(-123456789),
              Cell.Int32(100),
            ),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(5700L),
              Cell.Int64(-5700L),
              Cell.Int64(5L),
              Cell.Int64(9007199254740993L),
              Cell.Null,
              Cell.Int64(-123456789L),
              Cell.Int64(100L),
            ),
          ),
          input(
            "f",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(5.79),
              Cell.Float64(-5.79),
              Cell.Float64(5.0),
              Cell.Float64(579.0),
              Cell.Null,
              Cell.Float64(-123456.789),
              Cell.Float64(0.29),
            ),
          ),
          input(
            "g",
            ColumnKind.Float32,
            Vector(
              Cell.Float32(1.59f),
              Cell.Float32(-1.59f),
              Cell.Float32(1.5f),
              Cell.Float32(579.0f),
              Cell.Null,
              Cell.Float32(-123.456f),
              Cell.Float32(0.29f),
            ),
          ),
          input(
            "d",
            ColumnKind.Decimal(10, 2),
            Vector(
              Cell.Decimal(10, 2, 579L),
              Cell.Decimal(10, 2, -579L),
              Cell.Decimal(10, 2, 500L),
              Cell.Decimal(10, 2, 57900L),
              Cell.Null,
              Cell.Decimal(10, 2, -12345679L),
              Cell.Decimal(10, 2, 29L),
            ),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("abc"),
              Cell.Utf8("def"),
              Cell.Utf8("ghi"),
              Cell.Utf8("jkl"),
              Cell.Null,
              Cell.Utf8("mno"),
              Cell.Utf8("pqr"),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "ints" should "truncate toward zero at the places asked for" in {
    agree("select k, trunc(i) from w order by k")
    agree("select k, trunc(i, 0) from w order by k")
    agree("select k, trunc(i, 2) from w order by k")
    agree("select k, trunc(i, +1) from w order by k")
    agree("select k, trunc(i, -1) from w order by k")
    agree("select k, trunc(i, -3) from w order by k")
  }

  it should "keep a long above the double limit exact" in {
    agree("select k, trunc(j) from w order by k")
    agree("select k, trunc(j, -1) from w order by k")
    agree("select k, trunc(j, -3) from w order by k")
    agree("select k, trunc(j, 2) from w order by k")
  }

  "floats" should "truncate toward zero at the places asked for" in {
    agree("select k, trunc(f) from w order by k")
    agree("select k, trunc(f, 1) from w order by k")
    agree("select k, trunc(f, 2) from w order by k")
    agree("select k, trunc(f, -1) from w order by k")
    agree("select k, trunc(f, -2) from w order by k")
  }

  it should "keep a float32 in float32" in {
    agree("select k, trunc(g) from w order by k")
    agree("select k, trunc(g, 1) from w order by k")
    agree("select k, trunc(g, -1) from w order by k")
  }

  "decimals" should "truncate toward zero at the places asked for" in {
    agree("select k, trunc(d) from w order by k")
    agree("select k, trunc(d, 1) from w order by k")
    agree("select k, trunc(d, 2) from w order by k")
  }

  it should "truncate toward zero below the integer places" in {
    // `duckPaths` cannot oracle this form: DuckConformance's `decimalCell` strips trailing zeros
    // and clamps a negative scale to 0, turning DuckDB's 570 into 57. The expected cells below are
    // the DuckDB results from a direct probe; `samePaths` still checks optimize on/off and the
    // row path agree.
    val (scarlet, _) = samePaths("select k, trunc(d, -1) from w order by k", tables)
    scarlet shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(10, 0, 0L)),
      Vector(Cell.Int32(2), Cell.Decimal(10, 0, 0L)),
      Vector(Cell.Int32(3), Cell.Decimal(10, 0, 0L)),
      Vector(Cell.Int32(4), Cell.Decimal(10, 0, 570L)),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Decimal(10, 0, -123450L)),
      Vector(Cell.Int32(7), Cell.Decimal(10, 0, 0L)),
    )
  }

  it should "accept literals" in {
    agree("select k, trunc(5.79, 1), trunc(579, -1), trunc(-5.7) from w order by k")
  }

  "unsupported forms" should "be refused" in {
    refused("select k, trunc(s) from w order by k", "not supported", tables)
    refused("select k, trunc(i, k) from w order by k", "not supported", tables)
    refused("select k, trunc(i, 1.5) from w order by k", "not supported", tables)
    refused("select k, trunc(i, 1, 2) from w order by k", "not supported", tables)
  }
