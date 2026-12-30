package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1200: window functions over grouped aggregates. The same grouped select written as
 * one select (`sum(sum(v)) over ()`, `rank() over (order by sum(v) desc)`) is refused by
 * `SqlGroup`, which is on `fix/lead-launch-answers`; the aliased derived-table form agrees with
 * DuckDB, including over a 200,000-row table. DuckDB's rows for the refused forms are recorded in
 * the assignment's Results.
 */
final class TestWindowsOverAggregates1200 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "g",
        Array("x", "x", "y", "y", "z"),
        Array(true, true, true, true, false),
      ),
      WideInput.nullableInts("v", Array(10, 20, 5, 15, 7), Array(true, true, true, true, true)),
    ),
    1,
  )
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("g", Array.tabulate(200000)(i => i % 5)),
      WideInput
        .nullableInts("v", Array.tabulate(200000)(i => i % 37), Array.tabulate(200000)(_ => true)),
    ),
    1,
  )
  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "big" -> big)

  private val groupedRefusal =
    "a grouped select lists the keys, then count, sum, min, max, and count(distinct)"

  "a window over an aggregate in one grouped select" should "be refused by name" in {
    refused(
      "select g, sum(v), sum(sum(v)) over () as s from t group by g order by g",
      groupedRefusal,
      input,
    )
    refused(
      "select g, sum(v), rank() over (order by sum(v) desc) as r from t group by g order by g",
      groupedRefusal,
      input,
    )
    refused(
      "select g, count(*) as n, rank() over (order by sum(v) desc) as r from big group by g order by g",
      groupedRefusal,
      input,
    )
  }

  it should "agree with DuckDB through an aliased derived table" in {
    agreePaths(
      "select g, sv, sum(sv) over () as s from (select g, sum(v) as sv from t group by g) as sub order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(30L), Cell.Int64(57L)),
        Vector(Cell.Utf8("y"), Cell.Int64(20L), Cell.Int64(57L)),
        Vector(Cell.Null, Cell.Int64(7L), Cell.Int64(57L)),
      ),
      input,
    )
  }

  it should "agree with DuckDB over a 200,000-row table" in {
    agreePaths(
      "select g, sv, sum(sv) over (order by g) as run from (select g, sum(v) as sv from big group by g) as sub order by g",
      List(
        Vector(Cell.Int32(0), Cell.Int64(719961L), Cell.Int64(719961L)),
        Vector(Cell.Int32(1), Cell.Int64(719964L), Cell.Int64(1439925L)),
        Vector(Cell.Int32(2), Cell.Int64(719967L), Cell.Int64(2159892L)),
        Vector(Cell.Int32(3), Cell.Int64(719970L), Cell.Int64(2879862L)),
        Vector(Cell.Int32(4), Cell.Int64(719973L), Cell.Int64(3599835L)),
      ),
      input,
    )
  }
