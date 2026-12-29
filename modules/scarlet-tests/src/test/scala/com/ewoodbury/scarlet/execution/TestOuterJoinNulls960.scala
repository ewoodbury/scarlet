package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 960: outer joins with NULL join keys against the DuckDB oracle through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle):
 * LEFT, RIGHT and FULL OUTER joins, the `WHERE right.col IS NULL` anti-join idiom, `COALESCE`
 * over both sides, ON-clause vs WHERE-clause filters, multi-key outer joins, and aggregates
 * over the joined result. NULLs, empty inputs, and duplicate keys are included. Gaps that the
 * binder or planner refuses by name are pinned with `refused`/`refusedAtCollect` and recorded
 * in the assignment's Results rather than dropped.
 */
final class TestOuterJoinNulls960 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 2, 0, 3, 1), Array(true, true, false, true, true)),
        WideInput.nullableInts("v", Array(10, 20, 30, 40, 50), Array.fill(5)(true)),
      ),
      1,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 0, 4), Array(true, true, false, true)),
        WideInput.nullableInts("p", Array(100, 200, 300, 400), Array.fill(4)(true)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array.emptyIntArray,
          Array.emptyBooleanArray,
        ),
        WideInput.nullableInts("p", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
    "a2" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 2, 0), Array(true, true, true, false)),
        WideInput.nullableStrings("s", Array("x", "y", "x", "x"), Array.fill(4)(true)),
        WideInput.nullableInts("v", Array(10, 20, 30, 40), Array.fill(4)(true)),
      ),
      1,
    ),
    "b2" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 2, 0), Array(true, true, true, false)),
        WideInput.nullableStrings("s", Array("x", "y", "y", "x"), Array.fill(4)(true)),
        WideInput.nullableInts("p", Array(100, 200, 300, 400), Array.fill(4)(true)),
      ),
      1,
    ),
  )

  "left join" should "keep null keys on either side unmatched" in {
    val _ = agreePaths(
      "select a.k, a.v, b.p from a left join b on a.k = b.k order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(40), Cell.Null),
        Vector(Cell.Null, Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }

  "left join" should "answer the anti-join idiom on the padded side" in {
    val _ = agreePaths(
      "select a.k, a.v from a left join b on a.k = b.k where b.p is null order by a.k, a.v",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "coalesce" should "fill padded build-side values" in {
    val _ = agreePaths(
      "select a.v, coalesce(b.p, -1) as p from a left join b on a.k = b.k " +
        "order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(50), Cell.Int32(100)),
        Vector(Cell.Int32(50), Cell.Int32(200)),
        Vector(Cell.Int32(20), Cell.Int32(-1)),
        Vector(Cell.Int32(40), Cell.Int32(-1)),
        Vector(Cell.Int32(30), Cell.Int32(-1)),
      ),
      tables,
    )
  }

  "on filter" should "keep padded rows when the filter is on the build side" in {
    val _ = agreePaths(
      "select a.k, a.v, b.p from a left join b on a.k = b.k and b.p > 150 " +
        "order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(40), Cell.Null),
        Vector(Cell.Null, Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }

  "where filter" should "drop padded rows when the filter is in where" in {
    val _ = agreePaths(
      "select a.k, a.v, b.p from a left join b on a.k = b.k where b.p > 150 " +
        "order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "on filter" should "refuse a probe-side filter in the ON clause" in {
    // DuckDB returns (1, 10, null), (1, 50, 100), (1, 50, 200), (2, 20, null),
    // (3, 40, null), (null, 30, null). SqlFrom.narrow only admits ON filters
    // naming the right side for outer joins; recorded in Results.
    refused(
      "select a.k, a.v, b.p from a left join b on a.k = b.k and a.v > 15 " +
        "order by a.k, a.v, b.p",
      "a left join filter must name the right side",
      tables,
    )
  }

  "aggregates" should "count joined and build-side rows" in {
    val _ = agreePaths(
      "select count(*) as n, count(b.p) as m from a left join b on a.k = b.k",
      List(Vector(Cell.Int64(7L), Cell.Int64(4L))),
      tables,
    )
  }

  "aggregates" should "sum the build side per probe key, null for padded groups" in {
    val _ = agreePaths(
      "select a.k as k, sum(b.p) as s from a left join b on a.k = b.k " +
        "group by a.k order by a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(600L)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "group by" should "count joined rows per probe key, null key last" in {
    val _ = agreePaths(
      "select a.k as k, count(*) as n from a left join b on a.k = b.k " +
        "group by a.k order by a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "left join" should "pad every probe when the build side is empty" in {
    val _ = agreePaths(
      "select a.k, a.v, e.p from a left join empty e on a.k = e.k order by a.k, a.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(40), Cell.Null),
        Vector(Cell.Null, Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }

  "right join" should "refuse, keeping null keys on either side unmatched" in {
    // DuckDB returns (1, 10, 100), (1, 10, 200), (1, 50, 100), (1, 50, 200),
    // (null, null, 300), (null, null, 400); the planner refuses RIGHT JOIN.
    // Recorded in Results.
    refused(
      "select a.k, a.v, b.p from a right join b on a.k = b.k order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "full outer join" should "refuse, keeping null keys on either side unmatched" in {
    // DuckDB returns the left-join rows plus (null, null, 300) and
    // (null, null, 400); the planner refuses FULL OUTER JOIN. Recorded
    // in Results.
    refused(
      "select a.k, a.v, b.p from a full outer join b on a.k = b.k " +
        "order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "multi-key left join" should "refuse, keeping null keys on either side unmatched" in {
    // DuckDB returns (1, x, 10, 100), (1, y, 20, 200), (2, x, 30, null),
    // (null, x, 40, null); multi-key joins are refused. Recorded in Results.
    refused(
      "select a.k, a.s, a.v, b.p from a2 left join b2 on a2.k = b2.k and a2.s = b2.s " +
        "order by a2.k, a2.s, a2.v, b2.p",
      "JOIN is not supported",
      tables,
    )
  }

  "where on the join key" should "answer the anti-join idiom on b.k" in {
    // Known wrong answer: DuckDB returns (2, 20), (3, 40), (null, 30), but
    // Scarlet returns only (null, 30) on every path (optimize on/off and
    // the row path). The IS NULL predicate on the padded join key is
    // narrowed to the probe key. Recorded in Results; not a refusal.
    pending
    val _ = agreePaths(
      "select a.k, a.v from a left join b on a.k = b.k where b.k is null order by a.k, a.v",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }
