package com.ewoodbury.scarlet.sql

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.execution.{SqlBatch, SqlQueryCheck}

/**
 * Assignment 1592, part 1: any expression can be a group key. The key is computed as a column
 * before the group, then the select list, HAVING and ORDER BY match the key by its structure.
 */
final class TestGroupKeysExpressions1592
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableInts(
        "k",
        Array(1, 2, 1, 2, 3, 0, 3, 1),
        Array(true, true, true, true, true, false, true, true),
      ),
      WideInput.ints("v", Array(10, 20, 30, 40, 50, 60, 70, 80)),
      WideInput.nullableStrings(
        "s",
        Array("a", "bb", "ccc", "a", "bb", "", "ccc", ""),
        Array(true, true, true, true, true, false, true, true),
      ),
      WideInput.dates("d", Array(19723, 19724, 19723, 19725, 19724, 19723, 19725, 19724)),
    ),
    2,
  )

  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.strings("tag", Array("a", "b", "a", "b", "a", "b")),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.nullableInts("k", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("v", Array.empty[Int]),
      WideInput.nullableStrings("s", Array.empty[String], Array.empty[Boolean]),
      WideInput.dates("d", Array.empty[Int]),
    ),
    1,
  )

  private val rows = 131073
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(rows)(identity)),
      WideInput.nullableInts(
        "k",
        Array.tabulate(rows)(i => i % 100),
        Array.tabulate(rows)(i => i % 97 != 0),
      ),
      WideInput.nullableInts(
        "pre",
        Array.tabulate(rows)(i => (i % 100) % 5),
        Array.tabulate(rows)(i => i % 97 != 0),
      ),
      WideInput.strings("s", Array.tabulate(rows)(i => if i % 3 == 0 then "aa" else "bb")),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("t" -> t, "u" -> u, "empty" -> empty, "big" -> big)

  private val queries = Vector(
    "select k % 3 as m, count(*) as c from t group by k % 3 order by m nulls last",
    "select k % 3 as m, count(*) as c from t group by m order by m nulls last",
    "select k % 3, count(*) as c from t group by 1 order by 1 nulls last",
    "select k % 2 as p, id % 3 as q, count(*) as c from t group by k % 2, id % 3 order by p nulls last, q",
    "select k, v % 7 as m, count(*) as c from t group by k, v % 7 order by k nulls last, m",
    "select count(*) as c from t group by k % 3 order by 1",
    "select k + 1 as m, count(*) as c from t group by k + 1 order by m nulls last",
    "select k - 1 as m, count(*) as c from t group by k - 1 order by m nulls last",
    "select k * 2 as m, count(*) as c from t group by k * 2 order by m nulls last",
    "select v // 10 as m, count(*) as c from t group by v // 10 order by m",
    "select (k + 1) * 2 as m, count(*) as c from t group by (k + 1) * 2 order by m nulls last",
    "select mod(k, 2) as m, count(*) as c from t group by mod(k, 2) order by m nulls last",
    "select mod(k + 1, 3) as m, sum(v) as s from t group by mod(k + 1, 3) order by m nulls last",
    "select (k % 2) + 1 as m, count(*) as c from t group by (k % 2) + 1 order by m nulls last",
    "select k || '-' as m, count(*) as c from t group by k || '-' order by m nulls last",
    "select s || '!' as m, count(*) as c from t group by s || '!' order by m nulls last",
    "select name || 'x' as w, count(*) as c from (select s as name from t) q group by name || 'x' order by w nulls last",
    "select s || '-' || k as m, count(*) as c from t group by s || '-' || k order by m nulls last",
    "select concat(s, '!') as m, count(*) as c from t group by concat(s, '!') order by m nulls last",
    "select substring(s, 1, 2) as p, count(*) as c from t group by substring(s, 1, 2) order by p nulls last",
    "select upper(s) as p, count(*) as c from t group by upper(s) order by p nulls last",
    "select lower(s) as p, count(*) as c from t group by lower(s) order by p nulls last",
    "select trim(s) as p, count(*) as c from t group by trim(s) order by p nulls last",
    "select length(s) as p, count(*) as c from t group by length(s) order by p nulls last",
    "select replace(s, 'a', 'x') as p, count(*) as c from t group by replace(s, 'a', 'x') order by p nulls last",
    "select case when v >= 50 then 'big' else 'small' end as b, count(*) as c from t group by b order by b",
    "select case when k is null then 'none' when k > 1 then 'high' else 'low' end as b, count(*) as c from t group by case when k is null then 'none' when k > 1 then 'high' else 'low' end order by b",
    "select case k when 1 then 'one' when 2 then 'two' else 'other' end as c, count(*) as n from t group by c order by c",
    "select case when s is null then 'n' else substring(s, 1, 1) end as c, count(*) as n from t group by case when s is null then 'n' else substring(s, 1, 1) end order by c",
    "select coalesce(k, -1) as c, count(*) as n from t group by coalesce(k, -1) order by c",
    "select coalesce(s, 'none') as c, count(*) as n from t group by coalesce(s, 'none') order by c",
    "select nullif(k, 1) as c, count(*) as n from t group by nullif(k, 1) order by c nulls last",
    "select ifnull(s, '?') as c, count(*) as n from t group by ifnull(s, '?') order by c",
    "select cast(v as varchar) as c, count(*) as n from t group by cast(v as varchar) order by c",
    "select cast(k as bigint) as c, count(*) as n from t group by cast(k as bigint) order by c nulls last",
    "select cast(cast(id as varchar) as int) as c, count(*) as n from t group by cast(cast(id as varchar) as int) order by c",
    "select extract(year from d) as y, count(*) as n from t group by extract(year from d) order by y",
    "select extract(month from d) as m, count(*) as n from t group by extract(month from d) order by m",
    "select extract(dow from d) as m, count(*) as n from t group by extract(dow from d) order by m",
    "select length(upper(coalesce(s, 'q'))) as n, count(*) as c from t group by length(upper(coalesce(s, 'q'))) order by n",
    "select coalesce(cast(k as varchar), '?') as c, count(*) as n from t group by coalesce(cast(k as varchar), '?') order by c",
    "select k % 3 as m, sum(v) as s from t group by k % 3 having k % 3 = 1 order by m",
    "select k % 3 as m, count(*) as c from t group by m having m > 0 order by m",
    "select k % 3 as m, sum(v) as s from t group by m having sum(v) > 50 order by m",
    "select k % 3 as m, count(*) as c from t group by k % 3 order by k % 3 nulls last",
    "select count(*) as c from t group by case when k is null then 'n' else 'v' end order by 1",
    "select k % 2 as m, count(*) as n from t group by rollup(k % 2) order by m nulls last",
    "with c as (select k, v from t) select k % 2 as m, count(*) as n from c group by k % 2 order by m nulls last",
    "select m, count(*) as n from (select k % 3 as m from t) q group by m order by m nulls last",
    "select t.k % 2 as m, count(*) as n from t join u on t.id = u.id group by t.k % 2 order by m nulls last",
    "select case when v % 20 = 0 then 'a' else 'b' end as c, count(*) as n from t group by c order by c",
  )

  "an expression group key" should "agree with DuckDB across expressions and shapes" in {
    queries.foreach { sql =>
      val _ = withClue(sql)(duckPaths(sql, tables))
    }
  }

  "an expression group key" should "work on an empty input" in {
    Vector(
      "select k % 3 as m, count(*) as n from empty group by k % 3 order by m",
      "select s || '!' as m, count(*) as n from empty group by s || '!' order by m",
      "select case when k is null then 'n' else 'v' end as m, count(*) as n from empty group by m order by m",
    ).foreach { sql =>
      val _ = withClue(sql)(duckPaths(sql, tables))
    }
  }

  "an expression group key" should "agree with DuckDB over more than 131072 rows" in {
    Vector(
      "select k % 5 as m, count(*) as n from big group by k % 5 order by m nulls last",
      "select substring(s, 1, 1) as c, count(*) as n from big group by substring(s, 1, 1) order by c",
    ).foreach { sql =>
      val _ = withClue(sql)(duckPaths(sql, tables))
    }
  }

  "an expression group key" should "stay within twice the cost of a stored key" in {
    val computed = "select k % 5 as m, count(*) as n from big group by k % 5"
    val stored = "select pre as m, count(*) as n from big group by pre"
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(columnarExecution = true, optimize = true))
    try
      def run(sql: String): Long =
        val started = System.nanoTime()
        Sql.run(sql, tables) match
          case QueryResult.Rows(result) =>
            result.collect().size should be > 0
          case _ => fail(s"expected rows: $sql")
        System.nanoTime() - started
      // Warm both shapes, then take alternating samples so a drift hits both alike.
      (1 to 3).foreach { _ =>
        val _ = run(computed)
        val _ = run(stored)
      }
      val computedTimes = (1 to 5).map(_ => run(computed)).toVector
      val storedTimes = (1 to 5).map(_ => run(stored)).toVector
      val computedBest = computedTimes.foldLeft(Long.MaxValue)(Math.min)
      val storedBest = storedTimes.foldLeft(Long.MaxValue)(Math.min)
      info(s"computed ${computedBest / 1_000_000.0} ms, stored ${storedBest / 1_000_000.0} ms")
      computedBest.toDouble should be <= storedBest.toDouble * 2.0
    finally EngineConfig.set(saved)
  }

  "an invalid grouped select" should "still be refused" in {
    refused(
      "select k, v, count(*) as c from t group by k",
      "must be in the GROUP BY or inside an aggregate",
      tables,
    )
    refused(
      "select k % 2 as m, count(*) as c from t group by k % 3",
      "GROUP BY",
      tables,
    )
  }
