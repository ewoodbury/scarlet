package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1138: `COUNT(DISTINCT)` over several columns — `COUNT(DISTINCT a, b)`,
 * `COUNT(DISTINCT (a, b))`, several distinct counts in one query, grouped and ungrouped, with
 * `NULL`s in one of the columns, duplicates and an empty input.
 *
 * Several single-column distinct counts in one ungrouped select agree, and several distinct
 * counts per group agree since assignment 1597. Every multi-column form is still refused by name
 * in lead-owned `SqlConvert` (`that function is not supported` in `distinctAggregate`); each
 * shape is pinned with [[SqlQueryCheck.refused]] and DuckDB's answers recorded in the test name.
 * DuckDB counts `NULL`-containing tuples as distinct values, so `count(distinct (a, b))` over
 * the fixture is 8, not the 5 non-null pairs. The comma form `count(distinct a, b)` is rejected
 * by DuckDB too (binder error: no `count(INTEGER, INTEGER)`); only the parenthesized row form is
 * a DuckDB shape.
 *
 * Fixture (11 rows): g=x: (1,10,p,100), (1,10,p,100), (1,20,q,200), (2,20,null,200),
 * (4,40,s,400); g=y: (1,10,p,null), (3,30,r,300), (null,30,r,300), (2,null,null,null);
 * g=z: (null,null,null,null), (1,10,p,100).
 */
final class TestCountDistinctMultipleColumns1138 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.strings("g", Array("x", "x", "x", "x", "y", "y", "y", "y", "z", "z", "x")),
    WideInput.nullableInts(
      "a",
      Array(1, 1, 1, 2, 1, 3, 0, 2, 0, 1, 4),
      Array(true, true, true, true, true, true, false, true, false, true, true),
    ),
    WideInput.nullableInts(
      "b",
      Array(10, 10, 20, 20, 10, 30, 30, 0, 0, 10, 40),
      Array(true, true, true, true, true, true, true, false, false, true, true),
    ),
    WideInput.nullableStrings(
      "c",
      Array("p", "p", "q", "x", "p", "r", "r", "x", "x", "p", "s"),
      Array(true, true, true, false, true, true, true, false, false, true, true),
    ),
    WideInput.nullableLongs(
      "d",
      Array(100L, 100L, 200L, 200L, 0L, 300L, 300L, 0L, 0L, 100L, 400L),
      Array(true, true, true, true, false, true, true, false, false, true, true),
    ),
  )

  private def notSupported(sql: String): Unit = refused(sql, "that function is not supported", input)

  "several single-column distinct counts" should "ignore nulls in one ungrouped query" in {
    agreePaths(
      "select count(distinct a), count(distinct b), count(distinct c), count(distinct d) from t",
      List(Vector(Cell.Int64(4L), Cell.Int64(4L), Cell.Int64(4L), Cell.Int64(4L))),
      input,
    )
  }

  "two distinct counts per group" should "agree with DuckDB" in {
    agreePaths(
      "select g, count(distinct a), count(distinct c) from t group by g order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(3L), Cell.Int64(3L)),
        Vector(Cell.Utf8("y"), Cell.Int64(3L), Cell.Int64(2L)),
        Vector(Cell.Utf8("z"), Cell.Int64(1L), Cell.Int64(1L)),
      ),
      input,
    )
  }

  "count(distinct a, b)" should "stay refused (DuckDB rejects the comma form too)" in {
    notSupported("select count(distinct a, b) from t")
  }

  "count(distinct (a, b))" should "stay refused: DuckDB returns 8" in {
    notSupported("select count(distinct (a, b)) from t")
  }

  "count(distinct (a, b)) per group" should "stay refused: DuckDB returns (x,4),(y,4),(z,2)" in {
    notSupported("select g, count(distinct (a, b)) from t group by g order by g")
  }

  "count(distinct (a, b, c))" should "stay refused: DuckDB returns 8" in {
    notSupported("select count(distinct (a, b, c)) from t")
  }

  "count(distinct (a, d)) per group" should "stay refused: DuckDB returns (x,4),(y,4),(z,2)" in {
    notSupported("select g, count(distinct (a, d)) from t group by g order by g")
  }

  "count(distinct (a, b)) over an empty input" should "stay refused: DuckDB returns 0" in {
    notSupported("select count(distinct (a, b)) from t where 1 = 0")
  }

  "count(distinct (a, b)) per group over an empty input" should "stay refused: DuckDB returns no rows" in {
    notSupported("select g, count(distinct (a, b)) from t where 1 = 0 group by g order by g")
  }

  "count(distinct a) alongside a pair count" should "stay refused: DuckDB returns (4, 8)" in {
    notSupported("select count(distinct a), count(distinct (a, b)) from t")
  }

  "count(distinct (a, b)) with a filter" should "stay refused: DuckDB returns 4 for g = 'x'" in {
    notSupported("select count(distinct (a, b)) from t where g = 'x'")
  }

  "count(distinct (a, c))" should "stay refused: DuckDB returns 7" in {
    notSupported("select count(distinct (a, c)) from t")
  }

  "count(distinct (b, d))" should "stay refused: DuckDB returns 6" in {
    notSupported("select count(distinct (b, d)) from t")
  }

  "count(distinct (c, d)) per group" should "stay refused: DuckDB returns (x,4),(y,3),(z,2)" in {
    notSupported("select g, count(distinct (c, d)) from t group by g order by g")
  }

  "count(distinct (b, c)) per group" should "stay refused: DuckDB counts NULL-containing tuples" in {
    notSupported("select g, count(distinct (b, c)) from t group by g order by g")
  }
