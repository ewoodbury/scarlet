package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The right key of a left join is null on an unmatched row, wherever the statement names it. Every
 * query is compared with DuckDB. Both inputs hold a null key, a key only they have, and a key that
 * matches twice.
 */
class TestSqlLeftJoinRightKey extends AnyFlatSpec with SqlBatch with SqlDuckAnswers:

  private val here = Array(true, true, true, false, true)
  private val there = Array(true, true, false, true)

  private def inputs(left: WideInput, right: WideInput): Map[String, Dataset[Row]] = Map(
    "t" -> columns(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      left,
      WideInput.strings("s", Array("a", "b", "c", "d", "e")),
    ),
    "u" -> columns(
      right,
      WideInput.ints("id", Array(2, 3, 7, 8)),
      WideInput.strings("v", Array("one", "three", "null", "uno")),
    ),
    "w" -> columns(
      WideInput.nullableLongs("k", Array(1L, 2L, 0L, 9L), Array(true, true, false, true)),
      WideInput.ints("id", Array(1, 3, 4, 2)),
      WideInput.ints("n", Array(10, 20, 30, 40)),
    ),
  )

  private val longs = inputs(
    WideInput.nullableLongs("k", Array(1L, 1L, 2L, 0L, 9L), here),
    WideInput.nullableLongs("k", Array(1L, 3L, 0L, 1L), there),
  )

  private val kinds: List[(String, Map[String, Dataset[Row]])] = List(
    "an int" -> inputs(
      WideInput.nullableInts("k", Array(1, 1, 2, 0, 9), here),
      WideInput.nullableInts("k", Array(1, 3, 0, 1), there),
    ),
    "a long" -> longs,
    "a decimal" -> inputs(
      WideInput.nullableDecimals("k", 10, 2, Array(110L, 110L, 225L, 0L, 999L), here),
      WideInput.nullableDecimals("k", 10, 2, Array(110L, 700L, 0L, 110L), there),
    ),
    "a date" -> inputs(
      WideInput.nullableDates("k", Array(18292, 18292, 10956, 0, 18628), here),
      WideInput.nullableDates("k", Array(18292, 19000, 0, 18292), there),
    ),
  )

  kinds.foreach { (kind, tables) =>
    s"the right key of a left join on $kind" should "be null on an unmatched row" in {
      List(
        "select t.id, u.k from t left join u on t.k = u.k",
        "select t.k, u.k from t left join u on t.k = u.k",
        "select u.id, t.k from u left join t on u.k = t.k",
        "select t.id from t left join u on t.k = u.k where u.k is null",
        "select t.id from t left join u on t.k = u.k where u.k is not null",
        "select count(u.k) as n, count(*) as m from t left join u on t.k = u.k",
        "select u.k, count(*) as n from t left join u on t.k = u.k group by u.k",
        "select t.k, count(u.k) as n from t left join u on t.k = u.k group by t.k",
        "select t.id, u.v from t left join u on t.k = u.k order by u.k, t.id, u.v",
        "select t.id, u.k, w.n from t left join u on t.k = u.k join w on t.id = w.id",
      ).foreach(duckAnswers(_, tables))
    }
  }

  "an expression on the right key" should "read the null" in {
    List(
      "select t.id, coalesce(u.k, -1) as c from t left join u on t.k = u.k",
      "select t.id, case when u.k is null then 'miss' else 'hit' end as z " +
        "from t left join u on t.k = u.k",
      "select t.id, u.k + 1 as z from t left join u on t.k = u.k",
      "select t.id, t.k + u.k as z from t left join u on t.k = u.k",
      "select t.id from t left join u on t.k = u.k where u.k = 2",
      "select t.id from t left join u on t.k = u.k where u.k in (1, 2)",
      "select t.id from t left join u on t.k = u.k where not (u.k = 1)",
      "select t.id from t left join u on t.k = u.k where u.k = 1 or t.id = 5",
      "select t.id from t left join u on t.k = u.k where t.k = 2",
      "select sum(u.k), max(u.k), min(u.k) from t left join u on t.k = u.k",
    ).foreach(duckAnswers(_, longs))
  }

  "GROUP BY and HAVING" should "tell the two keys apart" in {
    List(
      "select t.k, u.k as uk, count(*) as n from t left join u on t.k = u.k group by t.k, u.k",
      "select t.k, u.k as uk, count(*) as n from t left join u on t.k = u.k " +
        "group by t.k, u.k having u.k is null",
      "select t.k, u.k as uk, count(*) as n from t left join u on t.k = u.k " +
        "group by t.k, u.k having t.k is null",
      "select u.k + 1 as z, count(*) as n from t left join u on t.k = u.k group by u.k + 1",
      "select t.id, count(distinct u.k) as c from t left join u on t.k = u.k group by t.id",
      "select u.k as a, t.k as b, count(*) as n from t left join u on t.k = u.k " +
        "group by rollup (t.k, u.k)",
    ).foreach(duckAnswers(_, longs))
  }

  "ORDER BY" should "tell the two keys apart" in {
    List(
      "select t.id from t left join u on t.k = u.k order by u.k, t.id",
      "select t.id, u.v from t left join u on t.k = u.k order by u.k desc, t.id, u.v",
      "select t.id, u.v from t left join u on t.k = u.k order by u.k + 1, t.id, u.v",
      "select t.id, u.k from t left join u on t.k = u.k order by t.k, t.id, u.v",
      "select distinct t.k as a, u.k as b from t left join u on t.k = u.k order by u.k, t.k",
      "select t.k, u.k as uk, count(*) as n from t left join u on t.k = u.k " +
        "group by t.k, u.k order by u.k, t.k",
    ).foreach(duckAnswers(_, longs))
  }

  "a chain of joins" should "carry the right key through the later ones" in {
    List(
      "select t.id, u.k as uk, w.k as wk from t left join u on t.k = u.k left join w on u.k = w.k",
      "select t.id, u.k as uk, w.k as wk from t left join u on t.k = u.k left join w on t.k = w.k",
      "select t.id, u.k as uk, w.k as wk from t left join u on t.k = u.k join w on u.k = w.k",
      "select t.id, u.k as uk, w.k as wk from t join u on t.k = u.k left join w on u.k = w.k",
      "select t.id, u.k as uk, w.n from t left join u on t.k = u.k join w on t.id = w.id " +
        "where u.k is null",
      "select a.id, b.id as bid from t a left join t b on a.k = b.id",
      "select a.id from t a left join u b on a.id = b.id where b.id is null",
    ).foreach(duckAnswers(_, longs))
  }

  "a derived table, a CTE, and a subquery" should "see the null" in {
    List(
      "select t.id, z.uk from t left join (select k as uk, v from u) z on t.k = z.uk",
      "with z as (select k, v from u) select t.id, z.k from t left join z on t.k = z.k",
      "with j as (select t.id, u.k from t left join u on t.k = u.k) " +
        "select id, k from j where k is null",
      "select x.k, count(*) as n from (select t.id, u.k from t left join u on t.k = u.k) x " +
        "group by x.k",
      "select t.id from t left join u on t.k = u.k " +
        "where exists (select 1 from w where w.k = u.k)",
      "select t.id from t left join u on t.k = u.k " +
        "where not exists (select 1 from w where w.k = u.k)",
      "select t.id from t left join u on t.k = u.k where u.k in (select k from w)",
      "select u.k from t left join u on t.k = u.k union all select k from w",
    ).foreach(duckAnswers(_, longs))
  }

  "a star" should "list the columns of both inputs" in {
    duckAnswers("select * from t left join u on t.k = u.k", longs)
    duckAnswers("select * from t a left join u b on a.k = b.k", longs)
  }

  "two columns of one name" should "each be read from its own table" in {
    List(
      "select t.id as a, u.id as b from t join u on t.k = u.k",
      "select u.id from t left join u on t.k = u.k",
      "select t.id from t join u on t.k = u.k where u.id = 8",
    ).foreach(duckAnswers(_, longs))
    refused("select id from t left join u on t.k = u.k", "on both sides of the join", longs)
    refused("select k from t left join u on t.k = u.k", "on both sides of the join", longs)
  }

  "a join that does not name the right key" should "not carry it" in {
    projections("select t.id, u.v from t left join u on t.k = u.k") shouldBe 1
    projections("select t.id, u.v from t left join u on t.k = u.k and u.k > 1") shouldBe 1
    projections("select t.id, u.k from t left join u on t.k = u.k") shouldBe 2
  }

  /** How many projections the bound plan has before any rewrite. */
  private def projections(sql: String): Int =
    Sql.run(sql, longs) match
      case QueryResult.Rows(found) =>
        "Project\\(".r.findAllIn(String.valueOf(found.plan)).size
      case QueryResult.Value(_, _) => fail("expected rows")
