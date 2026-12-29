package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1034: scalar subqueries in SELECT and WHERE, combined with GROUP BY, joins, and
 * NULL-producing subqueries, against the DuckDB oracle through [[SqlQueryCheck.agreePaths]]
 * (optimize on and off, the row path, and the DuckDB oracle). NULL keys, NULL values, duplicate
 * keys, and empty inputs are included. Grouped select lists refuse a scalar subquery by name
 * (SqlGroup, reserved), and a bare scalar select with no FROM is refused by name; both are pinned
 * with `refused`. Two plain select-list scalar cases use [[SqlQueryCheck.samePaths]] because
 * Scarlet widens a scalar aggregate to Int64 where DuckDB keeps Int32 (the same pin as
 * TestSqlSharedSubquery).
 */
final class TestScalarSubqueriesGrouped1034 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput
          .nullableInts("g", Array(1, 1, 2, 0, 2, 3), Array(true, true, true, false, true, true)),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 30, 40, 0, 50),
          Array(true, true, true, true, false, true),
        ),
      ),
      2,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("g", Array(1, 2, 2, 0, 4), Array(true, true, true, false, true)),
        WideInput
          .nullableInts("w", Array(100, 200, 300, 400, 500), Array(true, true, true, true, true)),
      ),
      2,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("g", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      2,
    ),
  )

  "WHERE" should "compare against an uncorrelated scalar subquery, grouped" in {
    val _ = agreePaths(
      "select g, count(*) from a where v > (select avg(v) from a) group by g order by g",
      List(
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "WHERE" should "compare against a correlated scalar subquery, grouped" in {
    val _ = agreePaths(
      "select g, count(*) from a where v = (select max(v) from a a2 where a2.g = a.g) group by g order by g",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "WHERE" should "drop rows when a scalar subquery matches no key" in {
    val _ = agreePaths(
      "select g, v from a where g = (select g from a where g = 99 limit 1)",
      List.empty,
      tables,
    )
  }

  "WHERE" should "drop rows when a scalar subquery yields NULL" in {
    val _ = agreePaths(
      "select g, count(*) from a where v > (select max(w) from b where b.g = 99) group by g order by g",
      List.empty,
      tables,
    )
  }

  "WHERE" should "compare against a scalar subquery below a threshold, grouped" in {
    val _ = agreePaths(
      "select g, sum(v) from a where v is not null and v > (select min(v) from a where g = 1) group by g order by g",
      List(
        Vector(Cell.Int32(1), Cell.Int64(20)),
        Vector(Cell.Int32(2), Cell.Int64(30)),
        Vector(Cell.Int32(3), Cell.Int64(50)),
        Vector(Cell.Null, Cell.Int64(40)),
      ),
      tables,
    )
  }

  "HAVING" should "compare against an uncorrelated scalar subquery" in {
    val _ = agreePaths(
      "select g, count(*) from a group by g having count(*) > (select count(*) from b where b.g = 1) order by g",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
      ),
      tables,
    )
  }

  "GROUP BY" should "publish nothing for an empty input" in {
    val _ = agreePaths("select g, count(*) from empty group by g order by g", List.empty, tables)
  }

  "SELECT" should "publish NULL for a scalar subquery that matches nothing" in {
    val _ = agreePaths(
      "select g, (select max(w) from b where b.g = 99) as m from a order by g, v",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "SELECT" should "repeat an uncorrelated scalar aggregate on every row" in {
    // DuckDB returns Int32(50); Scarlet widens the scalar aggregate to Int64.
    val (rows, _) = samePaths(
      "select g, v, (select max(v) from a) as m from a order by g, v",
      tables,
    )
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(50)),
      Vector(Cell.Int32(1), Cell.Int32(20), Cell.Int64(50)),
      Vector(Cell.Int32(2), Cell.Int32(30), Cell.Int64(50)),
      Vector(Cell.Int32(2), Cell.Null, Cell.Int64(50)),
      Vector(Cell.Int32(3), Cell.Int32(50), Cell.Int64(50)),
      Vector(Cell.Null, Cell.Int32(40), Cell.Int64(50)),
    )
  }

  "SELECT" should "resolve a correlated scalar subquery per row" in {
    val _ = agreePaths(
      "select g, (select max(v) from a a2 where a2.g = a.g) as m from a order by g, v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(30)),
        Vector(Cell.Int32(2), Cell.Int32(30)),
        Vector(Cell.Int32(3), Cell.Int32(50)),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "grouped SELECT" should "refuse an uncorrelated scalar subquery in the select list" in {
    // DuckDB returns (1, 2, 50), (2, 2, 50), (3, 1, 50), (null, 1, 50).
    refused(
      "select g, count(*), (select max(v) from a) as m from a group by g order by g",
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
      tables,
    )
  }

  "grouped SELECT" should "refuse a correlated scalar subquery in the select list" in {
    // DuckDB returns (1, 20), (2, 30), (3, 50), (null, null).
    refused(
      "select g, (select max(v) from a a2 where a2.g = a.g) as m from a group by g order by g",
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
      tables,
    )
  }

  "grouped SELECT" should "refuse a scalar subquery over a join" in {
    // DuckDB returns (1, 2, 100), (2, 4, 300).
    refused(
      "select a.g, count(*), (select max(w) from b where b.g = a.g) as m from a join b on a.g = b.g group by a.g order by a.g",
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
      tables,
    )
  }

  "a bare scalar select" should "be refused when it matches no rows" in {
    // DuckDB returns a single NULL row.
    refused(
      "select (select max(v) from a where g = 99) as m",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "a bare scalar select" should "be refused over an empty input" in {
    // DuckDB returns a single NULL row.
    refused("select (select max(v) from empty) as m", "that SQL syntax is not supported", tables)
  }
