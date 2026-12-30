package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1366: `ORDER BY ... LIMIT n OFFSET m` over joins, derived tables, DISTINCT, UNION ALL
 * and GROUP BY, against the DuckDB oracle through [[SqlQueryCheck.duckPaths]] (all three paths
 * plus DuckDB). Every ordering ends on a unique key, or on every selected key, so the result is
 * deterministic; `NULLS LAST` is explicit wherever the key can be NULL, and n and m cover 0, 1, 7
 * and past the end.
 */
final class TestDifferentialLimitOffset1366 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
        WideInput.nullableInts(
          "v",
          Array(50, 10, 40, 20, 60, 30, 70, 0, 0, 25, 55, 5),
          Array(true, true, true, true, true, true, true, true, false, true, true, true),
        ),
        WideInput.ints("g", Array(1, 1, 2, 2, 3, 3, 1, 2, 3, 1, 2, 3)),
      ),
      2,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)),
        WideInput.nullableInts(
          "w",
          Array(100, 200, 300, 150, 250, 120, 280, 90, 0, 210),
          Array(true, true, true, true, true, true, true, true, false, true),
        ),
      ),
      1,
    ),
  )

  private def check(sql: String): Unit =
    val _ = duckPaths(sql, tables)

  "an inner join" should "agree for limit 7 offset 0" in {
    check(
      "select a.k, a.v, b.w from a join b on b.k = a.k order by a.v asc nulls last, a.k limit 7 offset 0",
    )
  }

  "an inner join" should "agree for limit 0" in {
    check(
      "select a.k, a.v, b.w from a join b on b.k = a.k order by a.v asc nulls last, a.k limit 0",
    )
  }

  "an inner join" should "agree for limit 1 offset 3" in {
    check(
      "select a.k, a.v, b.w from a join b on b.k = a.k order by a.v asc nulls last, a.k limit 1 offset 3",
    )
  }

  "an inner join" should "agree for limit 7 offset 3" in {
    check(
      "select a.k, a.v, b.w from a join b on b.k = a.k order by a.v asc nulls last, a.k limit 7 offset 3",
    )
  }

  "an inner join" should "agree for an offset past the end" in {
    check(
      "select a.k, a.v, b.w from a join b on b.k = a.k order by a.v asc nulls last, a.k limit 7 offset 20",
    )
  }

  "an inner join" should "agree ordering descending with nulls last" in {
    check(
      "select a.k, a.v, b.w from a join b on b.k = a.k order by a.v desc nulls last, a.k limit 7 offset 0",
    )
  }

  "an inner join" should "agree ordering by an expression" in {
    check(
      "select a.k, a.v, b.w from a join b on b.k = a.k order by a.v + 1 asc nulls last, a.k limit 7 offset 0",
    )
  }

  "a left join with unmatched rows" should "agree ordering by the right key with nulls last" in {
    check(
      "select a.k, a.v, b.w from a left join b on b.k = a.k order by b.w asc nulls last, a.k limit 7 offset 3",
    )
  }

  "a left join with unmatched rows" should "agree ordering by the right key descending" in {
    check(
      "select a.k, a.v, b.w from a left join b on b.k = a.k order by b.w desc nulls last, a.k limit 7 offset 0",
    )
  }

  "a left join with unmatched rows" should "agree for limit 1 offset 3" in {
    check("select a.k, a.v, b.w from a left join b on b.k = a.k order by a.k limit 1 offset 3")
  }

  "a derived table with its own limit" should "agree with an outer limit and offset" in {
    check(
      "select q.k, q.v from (select k, v from a order by v asc nulls last, k limit 7 offset 3) q order by q.k limit 3 offset 1",
    )
  }

  "a derived table with its own limit" should "agree joined to the other table" in {
    check(
      "select q.k, q.v, b.w from (select k, v from a order by v asc nulls last, k limit 7 offset 3) q join b on b.k = q.k order by q.k limit 7 offset 0",
    )
  }

  "distinct" should "agree for limit 7 offset 3" in {
    check("select distinct g from a order by g limit 7 offset 3")
  }

  "distinct over a join" should "agree for limit 7 offset 3" in {
    check("select distinct a.g, b.w from a join b on b.k = a.k order by a.g, b.w limit 7 offset 3")
  }

  "union all" should "agree for limit 7 offset 3" in {
    check(
      "select k, v from a union all select k, w from b order by k, v limit 7 offset 3",
    )
  }

  "union all" should "agree for limit 1 offset 3" in {
    check("select k, v from a union all select k, w from b order by k, v limit 1 offset 3")
  }

  "group by with having" should "agree for limit 7 offset 0" in {
    check(
      "select g, count(*), sum(v) from a group by g having count(*) > 1 order by g limit 7 offset 0",
    )
  }

  "group by with having" should "agree ordering by the sum descending with nulls last" in {
    check(
      "select g, count(*), sum(v) from a group by g having count(*) >= 2 order by sum(v) desc nulls last, g limit 7 offset 3",
    )
  }

  "a filter removing most rows" should "agree for limit 7 offset 3" in {
    check("select k, v from a where v > 45 order by v asc nulls last, k limit 7 offset 3")
  }

  "a filter over a join" should "agree for limit 7 offset 3" in {
    check(
      "select a.k, a.v, b.w from a join b on b.k = a.k where a.v > 20 and b.w < 250 order by a.k limit 7 offset 3",
    )
  }

  "ordering by an expression over a join" should "agree for limit 7 offset 0" in {
    check(
      "select a.k, a.v, b.w from a join b on b.k = a.k order by a.v * 2 desc nulls last, a.k limit 7 offset 0",
    )
  }
