package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Differential tests for `GROUPING()` over `GROUPING SETS`, `ROLLUP`, and `CUBE` against DuckDB
 * through [[SqlQueryCheck.duckPaths]]. A set that keeps the key reports 0, a set that leaves it
 * out reports 1, and a genuine NULL key in the input still reports 0 for the sets that keep it.
 */
final class TestGroupingFunction_765 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val g: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(2),
              Cell.Null,
              Cell.Int32(3),
            ),
          ),
          input(
            "r",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("a"),
              Cell.Utf8("b"),
              Cell.Utf8("a"),
              Cell.Utf8("a"),
              Cell.Utf8("a"),
              Cell.Null,
            ),
          ),
          input(
            "i",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(10),
              Cell.Null,
              Cell.Int32(20),
              Cell.Int32(30),
              Cell.Int32(40),
              Cell.Null,
            ),
          ),
        ),
        2,
      ),
    )

  "GROUPING" should "report 0 for a kept key and 1 for the grand total" in {
    duckPaths(
      "select k, grouping(k) as gk, count(*) as c, sum(i) as si from g " +
        "group by grouping sets ((k), ()) order by k, c",
      g,
    )
  }

  it should "distinguish a genuine NULL key from an omitted key" in {
    duckPaths(
      "select k, r, grouping(k) as gk, grouping(r) as gr, count(*) as c, sum(i) as si from g " +
        "group by grouping sets ((k, r), (k), (r), ()) order by k, r, c, si, gk, gr",
      g,
    )
  }

  it should "encode both arguments as a bit mask, first argument highest" in {
    duckPaths(
      "select k, r, grouping(k, r) as mask, count(*) as c, sum(i) as si from g " +
        "group by grouping sets ((k, r), (k), (r), ()) order by k, r, c, si, mask",
      g,
    )
  }

  "ROLLUP" should "report each rolled-up key" in {
    duckPaths(
      "select k, r, grouping(k) as gk, grouping(r) as gr, count(*) as c, sum(i) as si from g " +
        "group by rollup(k, r) order by k, r, c, si, gk, gr",
      g,
    )
  }

  "CUBE" should "report the mask for every subset" in {
    duckPaths(
      "select k, r, grouping(k, r) as mask, count(*) as c, sum(i) as si from g " +
        "group by cube(k, r) order by k, r, c, si, mask",
      g,
    )
  }

  "GROUPING" should "stay refused under a plain GROUP BY" in {
    refused(
      "select k, grouping(k) as gk, count(*) as c from g group by k order by k",
      "that function is not supported",
      g,
    )
  }

  it should "stay refused for an argument that is not a group key" in {
    refused(
      "select k, grouping(i) as gi, count(*) as c from g " +
        "group by grouping sets ((k), ()) order by k, c",
      "a grouping argument is not a group by key",
      g,
    )
  }

  it should "stay refused with no arguments" in {
    refused(
      "select k, grouping() as gk, count(*) as c from g " +
        "group by grouping sets ((k), ()) order by k, c",
      "that function is not supported",
      g,
    )
  }
