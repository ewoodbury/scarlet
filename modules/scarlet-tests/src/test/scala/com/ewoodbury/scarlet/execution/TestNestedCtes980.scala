package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Nested and shadowed CTEs against the DuckDB oracle. A CTE defined with an inner `WITH`, `WITH`
 * inside a derived table or an `IN` subquery, chained CTEs with column-name aliases, inner CTE
 * names that shadow outer ones, scoping of an inner CTE, and CTEs over `UNION ALL` or with their
 * own `ORDER BY`/`LIMIT`. `NULL`s, an empty input, and duplicates are included. Every query runs
 * through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 */
final class TestNestedCtes980 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 0, 40, 50, 60, 10, 0),
          Array(true, true, false, true, true, true, true, false),
        ),
        WideInput.nullableStrings(
          "s",
          Array("a", "b", "a", "c", "b", "c", "a", "d"),
          Array(true, true, true, true, true, false, true, true),
        ),
      ),
      2,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("s", Array.empty[String], Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def kv(pairs: (Int, Cell)*): List[Vector[Cell]] =
    pairs.map { case (k, v) => Vector(Cell.Int32(k), v) }.toList

  private def ks(values: Int*): List[Vector[Cell]] =
    values.map(k => Vector(Cell.Int32(k))).toList

  "a cte defined with an inner with" should "see the inner name only" in {
    agreePaths(
      "with a as (with b as (select * from t where k > 1) select * from b where v > 15) " +
        "select k, v from a order by k",
      kv(2 -> Cell.Int32(20), 4 -> Cell.Int32(40), 5 -> Cell.Int32(50), 6 -> Cell.Int32(60)),
      tables,
    )
  }

  "a with inside a derived table" should "filter on the inner cte" in {
    agreePaths(
      "select k, v from (with b as (select * from t where k > 2) " +
        "select * from b where v is not null) d order by k",
      kv(4 -> Cell.Int32(40), 5 -> Cell.Int32(50), 6 -> Cell.Int32(60), 7 -> Cell.Int32(10)),
      tables,
    )
    agreePaths(
      "with base as (select * from t where k > 2) select k, v from " +
        "(with f as (select * from base where v > 25) select * from f) d order by k",
      kv(4 -> Cell.Int32(40), 5 -> Cell.Int32(50), 6 -> Cell.Int32(60)),
      tables,
    )
  }

  "a with inside an IN subquery" should "bind its ctes" in {
    agreePaths(
      "select k from t where k in (with b as (select k from t where v > 30) select k from b) " +
        "order by k",
      ks(4, 5, 6),
      tables,
    )
  }

  "chained ctes with column-name aliases" should "rename through the chain" in {
    agreePaths(
      "with a(x, y) as (select k, v from t), b(p, q) as (select x, y from a where y > 15) " +
        "select p, q from b order by p",
      kv(2 -> Cell.Int32(20), 4 -> Cell.Int32(40), 5 -> Cell.Int32(50), 6 -> Cell.Int32(60)),
      tables,
    )
    agreePaths(
      "with a(x, y) as (with b as (select k, v from t where k > 3) select * from b) " +
        "select x, y from a order by x",
      kv(
        4 -> Cell.Int32(40),
        5 -> Cell.Int32(50),
        6 -> Cell.Int32(60),
        7 -> Cell.Int32(10),
        8 -> Cell.Null,
      ),
      tables,
    )
  }

  "an inner cte shadowing an outer one" should "use the inner name inside" in {
    agreePaths(
      "with a as (select * from t where k <= 2), r as " +
        "(with a as (select * from t where k > 5) select * from a) select k from r order by k",
      ks(6, 7, 8),
      tables,
    )
    agreePaths(
      "with a as (select * from t where k <= 2), b as " +
        "(with a as (select * from t where k > 6) select * from a) " +
        "select k from b union all select k from a order by 1",
      ks(1, 2, 7, 8),
      tables,
    )
    agreePaths(
      "with a as (select * from t where k > 4) select k from " +
        "(with a as (select * from t where k <= 2) select * from a) d " +
        "union all select k from a order by 1",
      ks(1, 2, 5, 6, 7, 8),
      tables,
    )
  }

  "a cte over UNION ALL" should "keep duplicates" in {
    agreePaths(
      "with u as (select k from t where v > 40 union all select k from t where k = 1) " +
        "select k from u order by k",
      ks(1, 5, 6),
      tables,
    )
    agreePaths(
      "with u as (select k from t union all select k from t) select k from u order by k",
      ks(1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8),
      tables,
    )
  }

  "a cte with its own ORDER BY and LIMIT" should "limit before the outer read" in {
    agreePaths(
      "with a as (select * from t order by v desc limit 3) select k, v from a order by k",
      kv(4 -> Cell.Int32(40), 5 -> Cell.Int32(50), 6 -> Cell.Int32(60)),
      tables,
    )
    agreePaths(
      "with a as (select * from t order by k limit 2), b as (select * from a where k > 1) " +
        "select k from b order by k",
      ks(2),
      tables,
    )
  }

  "deeply nested withs" should "chain through three levels" in {
    agreePaths(
      "with a as (with b as (with c as (select * from t where v > 15) " +
        "select * from c where k > 2) select * from b where k < 6) select k from a order by k",
      ks(4, 5),
      tables,
    )
  }

  "an empty input" should "give no rows through a cte" in {
    agreePaths("with a as (select * from empty) select k from a order by k", List.empty, tables)
  }
