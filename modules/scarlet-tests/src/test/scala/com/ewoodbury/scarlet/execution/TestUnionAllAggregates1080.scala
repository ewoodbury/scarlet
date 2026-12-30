package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1080: aggregates, joins and ordering over `UNION ALL` of differently filtered
 * branches — complementary filters, an empty branch, a literal branch, a cast-compatible branch,
 * duplicates kept, an empty input table, and four branches. Set-operation ordering and limits were
 * pinned in 973; this suite takes the aggregation and join forms. Row queries run through
 * [[SqlQueryCheck.agreePaths]]; bare aggregates return a scalar value and use the local
 * [[scalarLong]]/[[scalarDouble]] helpers.
 */
final class TestUnionAllAggregates1080 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableInts(
        "k",
        Array(1, 1, 2, 2, 3, 0, 4, 1),
        Array(true, true, true, true, true, false, true, true),
      ),
      WideInput.ints("v", Array(10, 20, 5, 15, 100, 7, 50, 30)),
    ),
    2,
  )

  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.ints("k", Array(1, 2, 3, 1)),
      WideInput.ints("w", Array(100, 200, 300, 400)),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.ints("v", Array.empty)),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "u" -> u, "e" -> empty)

  private def scalarPair(
      sql: String,
      expected: List[Long],
      input: Map[String, Dataset[Row]],
  ): Unit =
    agreePaths(sql, List(expected.toVector.map(Cell.Int64.apply)), input)

  private def scalarDouble(sql: String, expected: Double, input: Map[String, Dataset[Row]]): Unit =
    agreePaths(sql, List(Vector(Cell.Float64(expected))), input)

  private def countRow(k: Cell, n: Long): Vector[Cell] = Vector(k, Cell.Int64(n))

  "complementary filters" should "group by key over the whole table" in {
    agreePaths(
      "select k, count(*) from (select k, v from t where v > 10 union all select k, v from t where v <= 10) x " +
        "group by k order by k asc nulls last",
      List(
        countRow(Cell.Int32(1), 3L),
        countRow(Cell.Int32(2), 2L),
        countRow(Cell.Int32(3), 1L),
        countRow(Cell.Int32(4), 1L),
        countRow(Cell.Null, 1L),
      ),
      tables,
    )
  }

  "disjoint filters" should "sum and count only the kept rows" in {
    scalarPair(
      "select sum(v), count(*) from (select v from t where v > 20 union all select v from t where v < 10) x",
      List(192L, 5L),
      tables,
    )
  }

  "duplicates" should "stay refused by name: a bare aggregate over a parenthesized UNION ALL" in {
    // DuckDB returns 9 (the table's 8 rows plus the one `v = 20` row). SqlDerived refuses the
    // parenthesized derived table for a bare aggregate; grouped forms over the same union work.
    refused(
      "select count(*) from (select v from t union all select v from t where v = 20)",
      "a parenthesized query is not supported",
      tables,
    )
  }

  "an empty branch" should "contribute no groups" in {
    agreePaths(
      "select k, count(*) from (select k from t where v > 1000 union all select k from t where v > 10) x " +
        "group by k order by k asc nulls last",
      List(
        countRow(Cell.Int32(1), 2L),
        countRow(Cell.Int32(2), 1L),
        countRow(Cell.Int32(3), 1L),
        countRow(Cell.Int32(4), 1L),
      ),
      tables,
    )
  }

  "a literal branch" should "stay refused by name: a literal-only UNION ALL arm" in {
    // DuckDB returns k = 1: 3, 2: 2, 3: 1, 4: 1, 9: 1, null: 1. SqlUnion.plainRows takes no
    // literal-only arm.
    refused(
      "select k, count(*) from (select k, v from t union all select 9, 999) x " +
        "group by k order by k asc nulls last",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "a join over the union" should "fan out per joined key" in {
    agreePaths(
      "select x.k, count(*) from (select k, v from t where v > 10 union all select k, v from t where v <= 10) x " +
        "join u on u.k = x.k group by x.k order by x.k",
      List(
        countRow(Cell.Int32(1), 6L),
        countRow(Cell.Int32(2), 2L),
        countRow(Cell.Int32(3), 1L),
      ),
      tables,
    )
  }

  "ordering over the union" should "sort every branch's values" in {
    agreePaths(
      "select v from (select v from t where v > 20 union all select v from t where v <= 20) x order by v",
      List(5, 7, 10, 15, 20, 30, 50, 100).map(v => Vector(Cell.Int32(v))),
      tables,
    )
  }

  "four branches" should "stay refused by name: a bare aggregate over a parenthesized UNION ALL" in {
    // DuckDB returns 8 (the four filtered branches tile the table). As for the duplicates case,
    // SqlDerived refuses the bare-aggregate derived table.
    refused(
      "select count(*) from (select v from t where v < 10 union all select v from t where v >= 10 and v < 20 " +
        "union all select v from t where v >= 20 and v < 50 union all select v from t where v >= 50)",
      "a parenthesized query is not supported",
      tables,
    )
  }

  "min and max over key branches" should "span the kept rows" in {
    agreePaths(
      "select min(v), max(v) from (select v from t where k = 1 union all select v from t where k = 2) x",
      List(Vector(Cell.Int32(5), Cell.Int32(30))),
      tables,
    )
  }

  "a cast-compatible branch" should "stay refused by name: a cast in a UNION ALL arm" in {
    /* DuckDB returns the Int64 groups k = 1: 3, 2: 2, 3: 1, 4: 1, 9: 1, null: 1.
     * SqlUnion.plainRows */
    // takes no cast in an arm.
    refused(
      "select k, count(*) from (select cast(k as bigint) as k, v from t union all select cast(9 as bigint) as k, 999 as v) x " +
        "group by k order by k asc nulls last",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "an empty input branch" should "stay refused by name: a bare aggregate over a parenthesized UNION ALL" in {
    // DuckDB returns 1 (only the `v > 90` branch contributes). As for the duplicates case,
    // SqlDerived refuses the bare-aggregate derived table.
    refused(
      "select count(*) from (select v from e union all select v from t where v > 90)",
      "a parenthesized query is not supported",
      tables,
    )
  }

  "a literal string branch" should "stay refused by name: a string literal in a UNION ALL arm" in {
    // DuckDB returns a: 3, b: 5. SqlExpr.side takes no string literal in this position.
    refused(
      "select tag, count(*) from (select 'a' as tag, v from t where v > 20 union all select 'b' as tag, v from t where v <= 20) x " +
        "group by tag order by tag",
      "a string is not supported",
      tables,
    )
  }

  "averaging over disjoint branches" should "average the kept values" in {
    scalarDouble(
      "select avg(v) from (select v from t where v > 20 union all select v from t where v < 10) x",
      38.4,
      tables,
    )
  }

  "summing with a doubled branch" should "double the kept rows" in {
    agreePaths(
      "select k, sum(v) from (select k, v from t union all select k, v from t where v > 20) x " +
        "group by k order by k asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(90L)),
        Vector(Cell.Int32(2), Cell.Int64(20L)),
        Vector(Cell.Int32(3), Cell.Int64(200L)),
        Vector(Cell.Int32(4), Cell.Int64(100L)),
        Vector(Cell.Null, Cell.Int64(7L)),
      ),
      tables,
    )
  }

  "distinct over a doubled union" should "list each value once" in {
    agreePaths(
      "select distinct v from (select v from t union all select v from t) x order by v",
      List(5, 7, 10, 15, 20, 30, 50, 100).map(v => Vector(Cell.Int32(v))),
      tables,
    )
  }
