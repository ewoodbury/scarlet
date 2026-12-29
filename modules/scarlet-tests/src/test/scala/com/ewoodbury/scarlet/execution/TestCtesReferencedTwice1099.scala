package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1099: non-recursive CTEs referenced two or three times with different filters. The
 * CTEs here are aggregating, so the same definition feeds a self-join, a triple join, a nested
 * CTE, and a join back to the base table, with NULL keys and an empty input included. A CTE
 * referenced through an `IN` subquery and a CTE that shadows a base table are covered too. Every
 * agreeing query runs through [[SqlQueryCheck.agreePaths]] against the DuckDB oracle. Shapes
 * Scarlet cannot evaluate — a recursive CTE, a global-aggregate CTE, an inequality join condition,
 * a comma join of two CTE references, and a self-join that projects the same column from both
 * sides — are pinned as named refusals with DuckDB's expected rows in the comments. Plain
 * twice-referenced CTEs and nested filter chains are already covered by `TestCteReuseJoins956`.
 */
final class TestCtesReferencedTwice1099 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array(1, 1, 2, 2, 3, 3, 0),
          Array(true, true, true, true, true, true, false),
        ),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 30, 0, 50, 60, 70),
          Array(true, true, true, false, true, true, true),
        ),
      ),
      2,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2, 4)), WideInput.ints("w", Array(100, 200, 400))),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def agree(sql: String, expected: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, expected, tables)

  "an aggregating cte" should "be joined to itself with different filters on each side" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select x.k, x.tot, y.tot from a x join a y on x.k = y.k " +
        "where x.tot > 25 and y.tot < 100 order by x.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int64(30)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(30)),
      ),
    )
  }

  "an aggregating cte" should "be joined to itself three times" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select x.k, x.tot, y.tot, z.tot from a x join a y on x.k = y.k " +
        "join a z on y.k = z.k where x.tot > 25 and y.tot < 100 order by x.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int64(30), Cell.Int64(30)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(30), Cell.Int64(30)),
      ),
    )
  }

  "an aggregating cte" should "be aggregated over a self-join" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select sum(x.tot), count(*) from a x join a y on x.k = y.k",
      List(Vector(Cell.Int64(170), Cell.Int64(3))),
    )
  }

  "an aggregating cte" should "feed a nested cte that uses it twice" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k), " +
        "b as (select x.k, sum(x.tot) as big, sum(y.tot) as small from a x join a y " +
        "on x.k = y.k group by x.k) select k, big, small from b order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int64(30)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(30)),
        Vector(Cell.Int32(3), Cell.Int64(110), Cell.Int64(110)),
      ),
    )
  }

  "two aggregating ctes" should "join on the grouped key" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k), " +
        "b as (select k, count(*) as n from t group by k) " +
        "select a.k, a.tot, b.n from a join b on a.k = b.k order by a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(110), Cell.Int64(2)),
      ),
    )
  }

  "an aggregating cte" should "join back to the base table" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select a.k, a.tot, t.v from a join t on a.k = t.k order by a.k, t.v",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int32(30)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int64(110), Cell.Int32(50)),
        Vector(Cell.Int32(3), Cell.Int64(110), Cell.Int32(60)),
      ),
    )
  }

  "an aggregating cte" should "be filtered by an IN subquery over itself" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select k, tot from a where k in (select k from a) order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30)),
        Vector(Cell.Int32(2), Cell.Int64(30)),
        Vector(Cell.Int32(3), Cell.Int64(110)),
      ),
    )
  }

  "a count cte" should "be joined to itself with a filter on one side" in {
    agree(
      "with a as (select k, count(*) as n from t group by k) " +
        "select x.k, x.n, y.n from a x join a y on x.k = y.k where x.n > 1 order by x.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(2), Cell.Int64(2)),
      ),
    )
  }

  "a count cte" should "be aggregated over a self-join" in {
    agree(
      "with a as (select k, count(*) as n from t group by k) " +
        "select sum(x.n), count(*) from a x join a y on x.k = y.k",
      List(Vector(Cell.Int64(6), Cell.Int64(3))),
    )
  }

  "an aggregating cte" should "left join itself, keeping the NULL-key group" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select x.k, y.tot from a x left join a y on x.k = y.k and y.tot > 50 order by x.k",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int64(110)),
        Vector(Cell.Null, Cell.Null),
      ),
    )
  }

  "an aggregating cte" should "join a second base table through its key" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select a.k, a.tot, u.w from a join u on a.k = u.k order by a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int32(200)),
      ),
    )
  }

  "a filtered cte" should "be joined to itself twice" in {
    agree(
      "with a as (select k, v from t where v > 15) " +
        "select x.k, y.v from a x join a y on x.k = y.k order by x.k, y.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(30)),
        Vector(Cell.Int32(3), Cell.Int32(50)),
        Vector(Cell.Int32(3), Cell.Int32(50)),
        Vector(Cell.Int32(3), Cell.Int32(60)),
        Vector(Cell.Int32(3), Cell.Int32(60)),
      ),
    )
  }

  "an aggregating cte over an empty input" should "join to itself with no rows" in {
    agree(
      "with a as (select k, sum(v) as tot from empty group by k) " +
        "select x.k, y.tot from a x join a y on x.k = y.k order by x.k",
      List.empty,
    )
  }

  "an aggregating cte" should "be ordered and limited after a self-join" in {
    agree(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select x.k, x.tot, y.tot from a x join a y on x.k = y.k " +
        "order by x.tot desc, x.k limit 2",
      List(
        Vector(Cell.Int32(3), Cell.Int64(110), Cell.Int64(110)),
        Vector(Cell.Int32(1), Cell.Int64(30), Cell.Int64(30)),
      ),
    )
  }

  "a cte" should "shadow a base table" in {
    agree(
      "with t as (select k, v * 2 as v from t) select k, v from t order by k, v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(40)),
        Vector(Cell.Int32(2), Cell.Int32(60)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(100)),
        Vector(Cell.Int32(3), Cell.Int32(120)),
        Vector(Cell.Null, Cell.Int32(140)),
      ),
    )
  }

  "a recursive cte" should "be refused by name" in {
    // DuckDB returns (1), (2), (3).
    refused(
      "with recursive a(k) as (select 1 union all select k + 1 from a where k < 3) " +
        "select k from a order by k",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "a global-aggregate cte" should "be refused by name" in {
    // DuckDB returns (240).
    refused(
      "with b as (select sum(v) as grand from t) select grand from b",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "a cte joined with an inequality condition" should "be refused by name" in {
    // DuckDB returns (3), (3).
    refused(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select x.k from a x join a y on x.k <> y.k where x.tot > 50 and y.tot < 50 order by x.k",
      "JOIN is not supported",
      tables,
    )
  }

  "two references to one cte" should "refuse a comma join" in {
    // DuckDB returns (3), (3), (NULL), (NULL).
    refused(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select x.k from a x, a y where x.tot > 50 and y.tot < 50 order by x.k",
      "JOIN is not supported",
      tables,
    )
  }

  "a self-join" should "refuse projecting the same column from both sides" in {
    // DuckDB returns (1, 1), (2, 2), (3, 3).
    refusedAtCollect(
      "with a as (select k, sum(v) as tot from t group by k) " +
        "select x.k, y.k from a x join a y on x.k = y.k order by x.k",
      "column names must be unique",
      tables,
    )
  }
