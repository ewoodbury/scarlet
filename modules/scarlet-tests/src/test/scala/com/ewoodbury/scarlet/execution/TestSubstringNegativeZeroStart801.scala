package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `substring` / `substr` with a negative or zero start and a negative length. Every query runs
 * through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle on
 * the same table, including a null and an empty string. A negative start counts from the end, a
 * start of 0 is just before the first character, and a negative length takes the range ending just
 * before the start.
 */
final class TestSubstringNegativeZeroStart801 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
            "s",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("Apple"),
              Cell.Utf8("banana"),
              Cell.Null,
              Cell.Utf8(""),
              Cell.Utf8("Éclair"),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "negative start" should "count from the end with no length" in {
    agree("select k, substring(s, -2) from w order by k")
    agree("select k, substring(s from -2) from w order by k")
    agree("select k, substr(s, -2) from w order by k")
  }

  it should "count from the end with a length" in {
    agree("select k, substr(s, -2, 1) from w order by k")
    agree("select k, substring(s, -2, 3) from w order by k")
    agree("select k, substring(s from -2 for 3) from w order by k")
    agree("select k, substring(s, -6) from w order by k")
  }

  it should "shrink the length when a negative start falls before the first character" in {
    agree("select k, substring(s, -6, 2) from w order by k")
    agree("select k, substring(s, -6, 5) from w order by k")
    agree("select k, substring(s, -6, 9) from w order by k")
    agree("select k, substring(s, -4, 3) from w order by k")
    agree("select k, substring(s from -6 for 2) from w order by k")
    agree("select k, substr(s, -6, 2) from w order by k")
  }

  "zero start" should "sit just before the first character" in {
    agree("select k, substring(s, 0, 3) from w order by k")
    agree("select k, substring(s, 0) from w order by k")
    agree("select k, substring(s from 0 for 3) from w order by k")
  }

  "negative length" should "take the range ending just before the start" in {
    agree("select k, substring(s from 2 for -1) from w order by k")
    agree("select k, substring(s, 3, -1) from w order by k")
    agree("select k, substring(s, 3, -5) from w order by k")
    agree("select k, substring(s, 1, -1) from w order by k")
    agree("select k, substring(s, 0, -1) from w order by k")
  }

  it should "keep a start past the end empty" in {
    agree("select k, substring(s, 10, 2) from w order by k")
    agree("select k, substring(s, 10) from w order by k")
  }

  "supported forms" should "keep today's results" in {
    agree("select k, substring(s, 2) from w order by k")
    agree("select k, substring(s, 2, 3) from w order by k")
    agree("select k, substr(s, 2, 3) from w order by k")
    agree("select k, substring(s from 2) from w order by k")
  }

  "non-literal bounds" should "still be refused" in {
    refused("select k, substring(s, k) from w order by k", "not supported", tables)
  }
