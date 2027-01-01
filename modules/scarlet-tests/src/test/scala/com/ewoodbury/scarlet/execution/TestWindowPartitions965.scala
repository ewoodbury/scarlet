package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 965: window functions over expression partitions, NULL partitions, and ties in
 * frames, against the DuckDB oracle. Every query runs through [[SqlQueryCheck.agreePaths]]
 * (optimize on and off, the row path, and the DuckDB oracle). A window over a `GROUP BY` result
 * works through a subquery; the same window written in one grouped select is refused, because
 * `SqlGroup` is on open lead branches — recorded in the assignment Results.
 */
final class TestWindowPartitions965 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
    WideInput.nullableStrings(
      "g",
      Array("x", "x", "x", "y", "y", "y", "x", "x"),
      Array(true, true, true, true, true, true, false, false),
    ),
    WideInput.nullableInts(
      "v",
      Array(10, 20, 20, 30, 40, 0, 10, 20),
      Array(true, true, true, true, true, false, true, true),
    ),
    WideInput.dates("dt", Array(20454, 20454, 20455, 20455, 20456, 20456, 20454, 20455)),
    WideInput.strings(
      "s",
      Array("alpha", "beta", "alpine", "gamma", "delta", "alpine", "beta", "gamma"),
    ),
  )

  "row_number" should "partition by a CASE expression" in {
    val _ = agreePaths(
      "select id, row_number() over (partition by case when v >= 20 then 'hi' else 'lo' end order by v, id) as rn from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(2L)),
        Vector(Cell.Int32(4), Cell.Int64(4L)),
        Vector(Cell.Int32(5), Cell.Int64(5L)),
        Vector(Cell.Int32(6), Cell.Int64(3L)),
        Vector(Cell.Int32(7), Cell.Int64(2L)),
        Vector(Cell.Int32(8), Cell.Int64(3L)),
      ),
      input,
    )
  }

  "row_number" should "partition by a CASE that labels a NULL key" in {
    val _ = agreePaths(
      "select id, row_number() over (partition by case when g is null then 'none' else g end order by id) as rn from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(3L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Int64(2L)),
        Vector(Cell.Int32(6), Cell.Int64(3L)),
        Vector(Cell.Int32(7), Cell.Int64(1L)),
        Vector(Cell.Int32(8), Cell.Int64(2L)),
      ),
      input,
    )
  }

  "rank and dense_rank" should "share peers, including a NULL partition" in {
    val ranks = List(
      Vector(Cell.Int32(1), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int64(2L)),
      Vector(Cell.Int32(3), Cell.Int64(2L)),
      Vector(Cell.Int32(4), Cell.Int64(1L)),
      Vector(Cell.Int32(5), Cell.Int64(2L)),
      Vector(Cell.Int32(6), Cell.Int64(3L)),
      Vector(Cell.Int32(7), Cell.Int64(1L)),
      Vector(Cell.Int32(8), Cell.Int64(2L)),
    )
    val _ = agreePaths(
      "select id, rank() over (partition by g order by v) as r from t order by id",
      ranks,
      input,
    )
    val _ = agreePaths(
      "select id, dense_rank() over (partition by g order by v) as r from t order by id",
      ranks,
      input,
    )
    val _ = agreePaths(
      "select id, dense_rank() over (partition by substr(s, 1, 2) order by v desc, id) as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Int64(1L)),
        Vector(Cell.Int32(6), Cell.Int64(3L)),
        Vector(Cell.Int32(7), Cell.Int64(2L)),
        Vector(Cell.Int32(8), Cell.Int64(2L)),
      ),
      input,
    )
  }

  "rank" should "skip after a tie, dense_rank should not" in {
    // A tie followed by a larger value separates the two: rank goes 1, 2, 2, 4
    // while dense_rank goes 1, 2, 2, 3. The fixtures above have no such shape.
    val ties = table(1)(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.ints("v", Array(10, 20, 20, 30)),
    )
    val _ = agreePaths(
      "select id, rank() over (order by v) as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(2L)),
        Vector(Cell.Int32(4), Cell.Int64(4L)),
      ),
      ties,
    )
    val _ = agreePaths(
      "select id, dense_rank() over (order by v) as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(2L)),
        Vector(Cell.Int32(4), Cell.Int64(3L)),
      ),
      ties,
    )
  }

  "rank" should "partition by a date part" in {
    val _ = agreePaths(
      "select id, rank() over (partition by date_part('year', dt) order by v, id) as r from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(3L)),
        Vector(Cell.Int32(3), Cell.Int64(4L)),
        Vector(Cell.Int32(4), Cell.Int64(6L)),
        Vector(Cell.Int32(5), Cell.Int64(7L)),
        Vector(Cell.Int32(6), Cell.Int64(8L)),
        Vector(Cell.Int32(7), Cell.Int64(2L)),
        Vector(Cell.Int32(8), Cell.Int64(5L)),
      ),
      input,
    )
  }

  "sum over" should "run by a substring partition, skipping NULL values" in {
    val _ = agreePaths(
      "select id, sum(v) over (partition by substr(s, 1, 1) order by id) as running from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10L)),
        Vector(Cell.Int32(2), Cell.Int64(20L)),
        Vector(Cell.Int32(3), Cell.Int64(30L)),
        Vector(Cell.Int32(4), Cell.Int64(30L)),
        Vector(Cell.Int32(5), Cell.Int64(40L)),
        Vector(Cell.Int32(6), Cell.Int64(30L)),
        Vector(Cell.Int32(7), Cell.Int64(30L)),
        Vector(Cell.Int32(8), Cell.Int64(50L)),
      ),
      input,
    )
  }

  "sum over" should "partition by a date and by a NULLable value" in {
    val _ = agreePaths(
      "select id, sum(v) over (partition by dt order by id) as total from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10L)),
        Vector(Cell.Int32(2), Cell.Int64(30L)),
        Vector(Cell.Int32(3), Cell.Int64(20L)),
        Vector(Cell.Int32(4), Cell.Int64(50L)),
        Vector(Cell.Int32(5), Cell.Int64(40L)),
        Vector(Cell.Int32(6), Cell.Int64(40L)),
        Vector(Cell.Int32(7), Cell.Int64(40L)),
        Vector(Cell.Int32(8), Cell.Int64(70L)),
      ),
      input,
    )
    val _ = agreePaths(
      "select id, sum(v) over (partition by v order by id) as total from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10L)),
        Vector(Cell.Int32(2), Cell.Int64(20L)),
        Vector(Cell.Int32(3), Cell.Int64(40L)),
        Vector(Cell.Int32(4), Cell.Int64(30L)),
        Vector(Cell.Int32(5), Cell.Int64(40L)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Int64(20L)),
        Vector(Cell.Int32(8), Cell.Int64(60L)),
      ),
      input,
    )
  }

  "sum over" should "use the peer group under the default RANGE frame and rows under ROWS" in {
    val _ = agreePaths(
      "select id, sum(v) over (partition by g order by v) as total from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10L)),
        Vector(Cell.Int32(2), Cell.Int64(50L)),
        Vector(Cell.Int32(3), Cell.Int64(50L)),
        Vector(Cell.Int32(4), Cell.Int64(30L)),
        Vector(Cell.Int32(5), Cell.Int64(70L)),
        Vector(Cell.Int32(6), Cell.Int64(70L)),
        Vector(Cell.Int32(7), Cell.Int64(10L)),
        Vector(Cell.Int32(8), Cell.Int64(30L)),
      ),
      input,
    )
    val _ = agreePaths(
      "select id, sum(v) over (partition by g order by v rows between unbounded preceding and current row) as total from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10L)),
        Vector(Cell.Int32(2), Cell.Int64(30L)),
        Vector(Cell.Int32(3), Cell.Int64(50L)),
        Vector(Cell.Int32(4), Cell.Int64(30L)),
        Vector(Cell.Int32(5), Cell.Int64(70L)),
        Vector(Cell.Int32(6), Cell.Int64(70L)),
        Vector(Cell.Int32(7), Cell.Int64(10L)),
        Vector(Cell.Int32(8), Cell.Int64(30L)),
      ),
      input,
    )
  }

  "count over" should "count the whole partition and slide one row each side" in {
    val _ = agreePaths(
      "select id, count(*) over (partition by g) as c from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(3L)),
        Vector(Cell.Int32(2), Cell.Int64(3L)),
        Vector(Cell.Int32(3), Cell.Int64(3L)),
        Vector(Cell.Int32(4), Cell.Int64(3L)),
        Vector(Cell.Int32(5), Cell.Int64(3L)),
        Vector(Cell.Int32(6), Cell.Int64(3L)),
        Vector(Cell.Int32(7), Cell.Int64(2L)),
        Vector(Cell.Int32(8), Cell.Int64(2L)),
      ),
      input,
    )
    val _ = agreePaths(
      "select id, count(*) over (partition by g order by v rows between 1 preceding and 1 following) as c from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(3L)),
        Vector(Cell.Int32(3), Cell.Int64(2L)),
        Vector(Cell.Int32(4), Cell.Int64(2L)),
        Vector(Cell.Int32(5), Cell.Int64(3L)),
        Vector(Cell.Int32(6), Cell.Int64(2L)),
        Vector(Cell.Int32(7), Cell.Int64(2L)),
        Vector(Cell.Int32(8), Cell.Int64(2L)),
      ),
      input,
    )
  }

  "avg over" should "average each partition, ignoring NULL values" in {
    val _ = agreePaths(
      "select id, avg(v) over (partition by g) as a from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Float64(16.666666666666668)),
        Vector(Cell.Int32(2), Cell.Float64(16.666666666666668)),
        Vector(Cell.Int32(3), Cell.Float64(16.666666666666668)),
        Vector(Cell.Int32(4), Cell.Float64(35.0)),
        Vector(Cell.Int32(5), Cell.Float64(35.0)),
        Vector(Cell.Int32(6), Cell.Float64(35.0)),
        Vector(Cell.Int32(7), Cell.Float64(15.0)),
        Vector(Cell.Int32(8), Cell.Float64(15.0)),
      ),
      input,
    )
  }

  "a window over a GROUP BY result" should "rank the groups through a subquery" in {
    val _ = agreePaths(
      "select g, c, rank() over (order by c) as r from (select g, count(*) as c from t group by g) q order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(3L), Cell.Int64(2L)),
        Vector(Cell.Utf8("y"), Cell.Int64(3L), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(2L), Cell.Int64(1L)),
      ),
      input,
    )
  }

  "a window" should "return no rows on empty input" in {
    val _ = agreePaths(
      "select id, row_number() over (partition by g order by id) as rn from t where v > 9999 order by id",
      List.empty[Vector[Cell]],
      input,
    )
  }

  "a window in one grouped select" should "be refused, as SqlGroup owns grouped selects" in {
    // DuckDB returns (x, 3, 2), (y, 3, 2), (null, 2, 1) and (x, 50, 2), (y, 70, 3),
    // (null, 30, 1); SqlGroup is on open lead branches, so this is recorded in the
    // assignment Results instead of fixed here.
    refused(
      "select g, count(*) as c, rank() over (order by c) as r from t group by g order by g",
      "column c is not in the table",
      input,
    )
    duckPaths(
      "select g, sum(v) as total, rank() over (order by sum(v)) as r from t group by g order by g",
      input,
    )
  }
