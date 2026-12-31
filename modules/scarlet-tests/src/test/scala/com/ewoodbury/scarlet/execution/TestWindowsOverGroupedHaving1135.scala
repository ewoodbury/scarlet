package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1135: window functions applied to the output of `GROUP BY` with `HAVING` — `SUM`,
 * `RANK` and `ROW_NUMBER` windows ordered by an aggregate, partitioned by a group key, and
 * filtered in an outer query. Every form is refused by name in lead-owned `SqlGroup` (`a grouped
 * select lists the keys, then count, sum, min, max, and count(distinct)`), so each shape is pinned
 * with [[SqlQueryCheck.refused]] and DuckDB's answers recorded in the test name.
 *
 * Groups in the fixture: g=1 -> sub1: 30 (n=2), sub2: 35 (n=2); g=2 -> sub1: 50 (n=2), sub2: null
 * (n=1); g=3 -> sub1: 50 (n=1), sub2: 60 (n=1); g=null -> sub1: 100 (n=1); g=4 -> sub1: null
 * (n=1). Sums by g: 1 -> 65, 2 -> 50, 3 -> 110, null -> 100, 4 -> null.
 */
final class TestWindowsOverGroupedHaving1135 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val s: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts(
        "g",
        Array(1, 1, 1, 2, 2, 3, 3, 1, 2, 0, 4),
        Array(true, true, true, true, true, true, true, true, true, false, true),
      ),
      WideInput.ints("sub", Array(1, 1, 2, 1, 2, 1, 2, 2, 1, 1, 1)),
      WideInput.nullableInts(
        "v",
        Array(10, 20, 30, 40, 0, 50, 60, 5, 10, 100, 0),
        Array(true, true, true, true, false, true, true, true, true, true, false),
      ),
    ),
    3,
  )

  private val tables: Map[String, Dataset[Row]] = Map("s" -> s)

  private def groupedWindow(sql: String, message: String): Unit =
    refused(sql, message, tables)

  "rank over an aggregate" should "stay refused: DuckDB returns (1,65,2),(2,50,4),(3,110,1),(4,null,5),(null,100,3)" in {
    groupedWindow(
      "select g, sum(v) as s, rank() over (order by s desc nulls last) from s group by g order by g nulls last",
      "column s is not in the table",
    )
  }

  "row_number over an aggregate" should "stay refused: DuckDB returns (1,4,1),(2,3,2),(3,2,3),(4,1,4),(null,1,5)" in {
    groupedWindow(
      "select g, count(*) as c, row_number() over (order by c desc, g asc nulls last) from s group by g order by g nulls last",
      "column c is not in the table",
    )
  }

  "rank partitioned by a group key" should "stay refused: DuckDB returns ranks 2,1 / 1,2 / 2,1 / 1 / 1" in {
    groupedWindow(
      "select g, sub, sum(v) as s, rank() over (partition by g order by s desc nulls last) from s group by g, sub order by g nulls last, sub",
      "column s is not in the table",
    )
  }

  "rank with HAVING" should "stay refused: DuckDB returns (1,65,2),(2,50,3),(3,110,1),(null,100,2)" in {
    groupedWindow(
      "select g, sum(v) as s, rank() over (order by s desc nulls last) from s group by g having sum(v) > 30 order by g nulls last",
      "column s is not in the table",
    )
  }

  "a running sum over a grouped count" should "stay refused: DuckDB returns (1,4,4),(2,3,7),(3,2,9)" in {
    groupedWindow(
      "select g, count(*) as c, sum(c) over (order by g nulls last) from s group by g having count(*) >= 2 order by g nulls last",
      "column c is not in the table",
    )
  }

  "a window inside a derived table" should "stay refused: DuckDB returns (1,65,2),(3,110,1)" in {
    duckPaths(
      "select g, s, r from (select g, sum(v) as s, rank() over (order by sum(v) desc nulls last) as r from s group by g) t where r <= 2 order by g nulls last",
      tables,
    )
  }

  "row_number partitioned by a group key" should "stay refused: DuckDB returns row numbers 1,2 / 1,2 / 1,2 / 1 / 1" in {
    groupedWindow(
      "select g, sub, count(*) as c, row_number() over (partition by g order by c desc, sub asc) as rn from s group by g, sub order by g nulls last, sub",
      "column c is not in the table",
    )
  }

  "a window over an empty grouped input" should "stay refused: DuckDB returns no rows" in {
    groupedWindow(
      "select g, sum(v) as s, rank() over (order by s desc nulls last) from s where v > 1000 group by g order by g nulls last",
      "column s is not in the table",
    )
  }

  "rank with a non-null HAVING" should "stay refused: DuckDB returns (1,65,2),(2,50,4),(3,110,1),(null,100,3)" in {
    groupedWindow(
      "select g, sum(v) as s, rank() over (order by s desc nulls last) from s group by g having sum(v) is not null order by g nulls last",
      "column s is not in the table",
    )
  }

  "a count window partitioned by a group key" should "stay refused: DuckDB returns pc 2,2 / 2,2 / 2,2 / 1 / 1" in {
    duckPaths(
      "select g, sub, sum(v) as s, count(*) over (partition by g) as pc from s group by g, sub order by g nulls last, sub",
      tables,
    )
  }

  "a grand-total window" should "stay refused: DuckDB returns sum(s) = 325 on every group" in {
    groupedWindow(
      "select g, sum(v) as s, sum(s) over () from s group by g order by g nulls last",
      "column s is not in the table",
    )
  }

  "the top group by window" should "stay refused: DuckDB returns (3, 110)" in {
    duckPaths(
      "select g, s from (select g, sum(v) as s, rank() over (order by sum(v) desc nulls last) as r from s group by g) t where r = 1",
      tables,
    )
  }

  "rank with a low HAVING" should "stay refused: DuckDB returns (2, 50, 1)" in {
    groupedWindow(
      "select g, sum(v) as s, rank() over (order by s asc nulls last) from s group by g having sum(v) < 60 order by g nulls last",
      "column s is not in the table",
    )
  }

  "a window sum over a grouped count" should "stay refused: DuckDB returns sum(c) = 11 on every group" in {
    groupedWindow(
      "select g, count(*) as c, sum(c) over () from s group by g order by g nulls last",
      "column c is not in the table",
    )
  }

  "rank over a grouped minimum" should "stay refused: DuckDB returns (1,5,1),(2,10,2),(3,50,3),(4,null,5),(null,100,4)" in {
    groupedWindow(
      "select g, min(v) as m, rank() over (order by m asc nulls last) from s group by g order by g nulls last",
      "column m is not in the table",
    )
  }
