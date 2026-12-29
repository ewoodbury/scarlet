package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `LEN`, `CHARACTER_LENGTH`, `UCASE`, `LCASE`, and `concat`/`||` over int, long, decimal, and bool
 * operands. Every query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row
 * path, and the DuckDB oracle on the same table, including nulls, an empty string, and `Éclair`.
 * Lengths compare by value, as `length` already returns Int32 where DuckDB returns Int64.
 */
final class TestStringAliasesConcatCasts810 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  "len and character_length" should "match length, including empty, null, and Éclair" in {
    agree("select k, len(s), character_length(s), length(s) from w order by k")
    agree("select k, len('Éclair'), character_length('Éclair') from w order by k")
    agree("select k, len('') from w order by k")
    agree("select k, len(null), character_length(null) from w order by k")
  }

  "ucase and lcase" should "match upper and lower, keeping null" in {
    agree("select k, ucase(s), lcase(s), upper(s), lower(s) from w order by k")
    agree("select k, ucase('Éclair'), lcase('ÉCLAIR') from w order by k")
    agree("select k, ucase(null), lcase(null) from w order by k")
  }

  "concat" should "cast int, long, decimal, and bool operands to text" in {
    agree("select k, concat(s, i) from w order by k")
    agree("select k, concat(s, j) from w order by k")
    agree("select k, concat(s, d) from w order by k")
    agree("select k, concat(s, b) from w order by k")
    agree("select k, concat(i, j) from w order by k")
    agree("select k, concat(d, b, i) from w order by k")
  }

  it should "skip null arguments, including a null literal" in {
    agree("select k, concat(s, null, i) from w order by k")
    agree("select k, concat(null, i) from w order by k")
    agree("select k, concat(null, null) from w order by k")
    agree("select k, concat(s, null) from w order by k")
  }

  "||" should "cast int, long, decimal, and bool operands to text" in {
    agree("select k, s || i from w order by k")
    agree("select k, i || s from w order by k")
    agree("select k, s || d from w order by k")
    agree("select k, s || b from w order by k")
    agree("select k, i || j from w order by k")
    agree("select k, j || s from w order by k")
  }

  it should "return null when either side is null" in {
    agree("select k, s || null from w order by k")
    agree("select k, null || s from w order by k")
    agree("select k, null || null from w order by k")
  }

  "float operands" should "stay refused in concat and ||" in {
    refused(
      "select k, concat(s, f) from w order by k",
      "concat of Float64 is not supported",
      tables,
    )
    refused("select k, s || f from w order by k", "|| of Float64 is not supported", tables)
    refused("select k, f || s from w order by k", "|| of Float64 is not supported", tables)
  }

  "strlen and octet_length" should "stay refused" in {
    refused("select k, strlen(s) from w order by k", "is not supported", tables)
    refused("select k, octet_length(s) from w order by k", "is not supported", tables)
  }

  "an existing text function" should "still match DuckDB" in {
    agree("select k, upper(s), trim(s), reverse(s) from w order by k")
    agree("select k, concat(s, s) from w order by k")
  }
