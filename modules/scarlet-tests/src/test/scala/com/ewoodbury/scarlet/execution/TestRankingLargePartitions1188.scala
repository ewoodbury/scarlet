package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1188: `ROW_NUMBER`, `RANK`, and `DENSE_RANK` over ties, NULL ordering keys, and
 * several partition keys, including three queries over a 200,000-row table, filtered in an outer
 * query. All agree with DuckDB. A parenthesized derived table without an alias is refused by name,
 * as pinned.
 */
final class TestRankingLargePartitions1188 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "g",
        Array("x", "x", "x", "y", "y", ""),
        Array(true, true, true, true, true, false),
      ),
      WideInput.nullableInts(
        "v",
        Array(10, 10, 20, 30, 0, 40),
        Array(true, true, true, true, true, false),
      ),
      WideInput.ints("h", Array(1, 2, 1, 2, 1, 2)),
    ),
    1,
  )
  private val te: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings("g", Array.empty[String], Array.empty[Boolean]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("h", Array.empty[Int]),
    ),
    1,
  )
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("g", Array.tabulate(200000)(i => i % 4)),
      WideInput.ints("v", Array.tabulate(200000)(i => i % 50)),
      WideInput.ints("k", Array.tabulate(200000)(i => i % 7)),
    ),
    1,
  )
  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "te" -> te, "big" -> big)

  "row_number, rank, and dense_rank" should "agree with DuckDB on ties and NULL ordering keys" in {
    agreePaths(
      "select g, v, row_number() over (partition by g order by v) as r from t order by g, v, r",
      List(
        Vector(Cell.Utf8("x"), Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Utf8("x"), Cell.Int32(10), Cell.Int64(2L)),
        Vector(Cell.Utf8("x"), Cell.Int32(20), Cell.Int64(3L)),
        Vector(Cell.Utf8("y"), Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Utf8("y"), Cell.Int32(30), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1L)),
      ),
      input,
    )
    agreePaths(
      "select g, v, rank() over (partition by g order by v) as r from t order by g, v, r",
      List(
        Vector(Cell.Utf8("x"), Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Utf8("x"), Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Utf8("x"), Cell.Int32(20), Cell.Int64(3L)),
        Vector(Cell.Utf8("y"), Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Utf8("y"), Cell.Int32(30), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1L)),
      ),
      input,
    )
    agreePaths(
      "select g, v, dense_rank() over (partition by g order by v desc) as r from t order by g, v desc, r",
      List(
        Vector(Cell.Utf8("x"), Cell.Int32(20), Cell.Int64(1L)),
        Vector(Cell.Utf8("x"), Cell.Int32(10), Cell.Int64(2L)),
        Vector(Cell.Utf8("x"), Cell.Int32(10), Cell.Int64(2L)),
        Vector(Cell.Utf8("y"), Cell.Int32(30), Cell.Int64(1L)),
        Vector(Cell.Utf8("y"), Cell.Int32(0), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1L)),
      ),
      input,
    )
    agreePaths(
      "select g, h, v, rank() over (partition by g, h order by v) as r from t order by g, h, v",
      List(
        Vector(Cell.Utf8("x"), Cell.Int32(1), Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Utf8("x"), Cell.Int32(1), Cell.Int32(20), Cell.Int64(2L)),
        Vector(Cell.Utf8("x"), Cell.Int32(2), Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Utf8("y"), Cell.Int32(1), Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Utf8("y"), Cell.Int32(2), Cell.Int32(30), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int32(2), Cell.Null, Cell.Int64(1L)),
      ),
      input,
    )
  }

  it should "agree when filtered in an outer query, and on empty input" in {
    agreePaths(
      "select g, v, r from (select g, v, rank() over (partition by g order by v) as r from t) as sub " +
        "where r = 1 order by g, v",
      List(
        Vector(Cell.Utf8("x"), Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Utf8("x"), Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Utf8("y"), Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1L)),
      ),
      input,
    )
    agreePaths(
      "select g, v, row_number() over (partition by g order by v) as r from te order by g, v",
      List.empty,
      input,
    )
    refused(
      "select g, v, r from (select g, v, rank() over (partition by g order by v) as r from t) where r = 1",
      "a parenthesized query is not supported",
      input,
    )
  }

  it should "agree over a 200,000-row table with tied ordering keys" in {
    agreePaths(
      "select g, count(*) as n from (select g, row_number() over (partition by g order by v, k, g) as r " +
        "from big) as sub where r <= 2 group by g order by g",
      List(
        Vector(Cell.Int32(0), Cell.Int64(2L)),
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(2L)),
      ),
      input,
    )
    agreePaths(
      "select g, v, count(*) as n from (select g, v, dense_rank() over (partition by g order by v) as d " +
        "from big) as sub where d <= 3 group by g, v order by g, v",
      List(
        Vector(Cell.Int32(0), Cell.Int32(0), Cell.Int64(2000L)),
        Vector(Cell.Int32(0), Cell.Int32(2), Cell.Int64(2000L)),
        Vector(Cell.Int32(0), Cell.Int32(4), Cell.Int64(2000L)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(2000L)),
        Vector(Cell.Int32(1), Cell.Int32(3), Cell.Int64(2000L)),
        Vector(Cell.Int32(1), Cell.Int32(5), Cell.Int64(2000L)),
        Vector(Cell.Int32(2), Cell.Int32(0), Cell.Int64(2000L)),
        Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int64(2000L)),
        Vector(Cell.Int32(2), Cell.Int32(4), Cell.Int64(2000L)),
        Vector(Cell.Int32(3), Cell.Int32(1), Cell.Int64(2000L)),
        Vector(Cell.Int32(3), Cell.Int32(3), Cell.Int64(2000L)),
        Vector(Cell.Int32(3), Cell.Int32(5), Cell.Int64(2000L)),
      ),
      input,
    )
    agreePaths(
      "select g, v, count(*) as n from (select g, v, rank() over (partition by g order by v) as r " +
        "from big) as sub where r <= 2 group by g, v order by g, v",
      List(
        Vector(Cell.Int32(0), Cell.Int32(0), Cell.Int64(2000L)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int64(2000L)),
        Vector(Cell.Int32(2), Cell.Int32(0), Cell.Int64(2000L)),
        Vector(Cell.Int32(3), Cell.Int32(1), Cell.Int64(2000L)),
      ),
      input,
    )
  }
