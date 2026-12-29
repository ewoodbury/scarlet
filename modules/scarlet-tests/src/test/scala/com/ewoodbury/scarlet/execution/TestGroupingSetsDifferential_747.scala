package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Differential tests for `GROUPING SETS`, `ROLLUP`, and `CUBE` against DuckDB through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and DuckDB on the same tables. A
 * key a grouping set leaves out reads NULL, and a genuine NULL key in the input also reads NULL.
 */
final class TestGroupingSetsDifferential_747 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
          input(
            "a",
            ColumnKind.Decimal(10, 2),
            Vector(
              Cell.Decimal(10, 2, 150L),
              Cell.Decimal(10, 2, 250L),
              Cell.Null,
              Cell.Decimal(10, 2, 50L),
              Cell.Decimal(10, 2, 75L),
              Cell.Null,
            ),
          ),
        ),
        2,
      ),
    )

  private val empty: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          input("k", ColumnKind.Int32, Vector.empty),
          input("r", ColumnKind.Utf8, Vector.empty),
          input("i", ColumnKind.Int32, Vector.empty),
          input("a", ColumnKind.Decimal(10, 2), Vector.empty),
        ),
        2,
      ),
    )

  "GROUPING SETS" should "aggregate one set and the grand total" in {
    duckPaths(
      "select k, count(*) as c, sum(i) as si, min(i) as mi, max(i) as xi, sum(a) as sa " +
        "from g group by grouping sets ((k), ()) order by k, c",
      g,
    )
  }

  it should "keep duplicate sets" in {
    duckPaths(
      "select k, count(*) as c, sum(i) as si from g group by grouping sets ((k), (k), ()) " +
        "order by k, c",
      g,
    )
  }

  it should "cover both keys and the grand total" in {
    duckPaths(
      "select k, r, count(*) as c, sum(i) as si, avg(i) as ai from g " +
        "group by grouping sets ((k, r), (k), (r), ()) order by k, r, c, si, ai",
      g,
    )
  }

  "ROLLUP" should "roll up one key" in {
    duckPaths(
      "select k, count(*) as c, sum(i) as si from g group by rollup(k) order by k, c",
      g,
    )
  }

  it should "roll up two keys" in {
    duckPaths(
      "select k, r, count(*) as c, sum(i) as si, count(distinct i) as di from g " +
        "group by rollup(k, r) order by k, r, c, si, di",
      g,
    )
  }

  "CUBE" should "cover every subset of two keys" in {
    duckPaths(
      "select k, r, count(*) as c, sum(i) as si, sum(a) as sa from g " +
        "group by cube(k, r) order by k, r, c, si, sa",
      g,
    )
  }

  "grouping sets" should "honor HAVING on an aggregate" in {
    duckPaths(
      "select k, count(*) as c, sum(i) as si from g group by grouping sets ((k), ()) " +
        "having sum(i) > 15 order by k, c",
      g,
    )
  }

  it should "honor LIMIT over the combined result" in {
    duckPaths(
      "select k, count(*) as c, sum(i) as si from g group by rollup(k) order by k, c limit 2",
      g,
    )
  }

  it should "return one grand-total row over empty input" in {
    duckPaths(
      "select k, count(*) as c, sum(i) as si, min(i) as mi, max(i) as xi, avg(i) as ai, " +
        "sum(a) as sa from g group by grouping sets ((k), ()) order by k, c",
      empty,
    )
  }
