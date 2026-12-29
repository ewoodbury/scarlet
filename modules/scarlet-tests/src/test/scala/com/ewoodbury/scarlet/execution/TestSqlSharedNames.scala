package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Tables that share every column name, against DuckDB. Each query runs over a few rows and over
 * more than 1,024, where a distinct and a group take another path. `t1` and `t2` also hold nulls
 * in `k` and `v`.
 */
class TestSqlSharedNames extends AnyFlatSpec with SqlBatch with SqlDuckAnswers:

  /** `id` is unique, `k` repeats, and `v` differs between tables on the same `id`. */
  private def table(rows: Int, first: Int, seed: Int, nulls: Boolean): Dataset[Row] =
    val present = Array.tabulate(rows)(at => !nulls || at % 5 != seed % 5)
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(rows)(_ + first)),
        WideInput.nullableLongs("k", Array.tabulate(rows)(at => (at * seed % 7).toLong), present),
        WideInput.nullableInts("v", Array.tabulate(rows)(at => at * seed % 11 - 3), present),
        WideInput.strings("s", Array.tabulate(rows)(at => s"n${(at + seed) % 4}")),
      ),
      3,
    )

  private def tables(rows: Int): Map[String, Dataset[Row]] = Map(
    "t1" -> table(rows, 0, 3, nulls = true),
    "t2" -> table(rows, 2, 5, nulls = true),
    "t3" -> table(rows, 1, 2, nulls = false),
  )

  private val inputs = List("a few rows" -> tables(9), "1,500 rows" -> tables(1500))

  private def agree(what: String)(statements: String*): Unit =
    inputs.foreach { (size, input) =>
      what should s"agree with DuckDB over $size" in {
        statements.foreach(duckAnswers(_, input))
      }
    }

  agree("a qualifier with no alias")(
    "select t2.v from t1 join t2 on t1.id = t2.id",
    "select t1.v as a, t2.v as b from t1 join t2 on t1.id = t2.id",
    "select t1.id from t1 join t2 on t1.id = t2.id where t2.v > 2",
    "select t1.id from t1 join t2 on t1.id = t2.id where t1.v > 2 and t2.v is not null",
    "select t2.v, count(*) as n from t1 join t2 on t1.id = t2.id group by t2.v",
    "select t2.s, sum(t2.v) as a, sum(t1.v) as b from t1 join t2 on t1.id = t2.id group by t2.s",
    "select sum(t2.v) as a, max(t1.v) as b from t1 join t2 on t1.id = t2.id",
    "select t1.id, case when t2.v > 0 then t2.v else t1.v end as z " +
      "from t1 join t2 on t1.id = t2.id",
    "select t1.id, sum(t2.v) over (partition by t2.s order by t2.id) as z " +
      "from t1 join t2 on t1.id = t2.id",
    "select t2.v from t1, t2 where t1.id = t2.id and t2.s = 'n1'",
  )

  agree("a qualifier with an alias")(
    "select b.v from t1 a join t2 b on a.id = b.id",
    "select a.v as x, b.v as y from t1 a join t1 b on a.id = b.v",
    "select b.s, count(a.v) as n from t1 a join t2 b on a.id = b.id group by b.s",
  )

  agree("ORDER BY")(
    "select a.id as x from t1 a join t2 b on a.id = b.id order by b.v, a.id limit 5",
    "select t1.id as x from t1 join t2 on t1.id = t2.id order by t2.v desc, t1.id limit 5",
    "select t1.v, t2.v as w from t1 join t2 on t1.id = t2.id order by t2.v, t1.v, t1.id",
    "select t1.id from t1 join t2 on t1.id = t2.id order by t2.v + t1.v, t1.id",
    "select t1.s, t2.s as r, count(*) as n from t1 join t2 on t1.id = t2.id " +
      "group by t1.s, t2.s order by t2.s, t1.s",
  )

  agree("a left join")(
    "select t1.id, t2.id as r, t2.v from t1 left join t2 on t1.id = t2.id",
    "select t1.id from t1 left join t2 on t1.id = t2.id where t2.id is null",
    "select t1.id, t2.v as r from t1 left join t2 on t1.id = t2.v",
    "select t2.id, count(*) as n from t1 left join t2 on t1.id = t2.id group by t2.id",
    "select t1.id, t2.id as r from t1 left join t2 on t1.id = t2.id and t2.v > 0",
    "select * from t1 left join t2 on t1.id = t2.id",
  )

  agree("a chain of joins")(
    "select t1.v as a, t2.v as b, t3.v as c from t1 join t2 on t1.id = t2.id " +
      "join t3 on t2.id = t3.id",
    "select t1.id, t2.v as b, t3.v as c from t1 left join t2 on t1.id = t2.id " +
      "left join t3 on t2.id = t3.id",
    "select t3.s, sum(t2.v) as z from t1 join t2 on t1.id = t2.id " +
      "left join t3 on t1.id = t3.id group by t3.s",
    "select t2.v, t3.v as c from t1, t2, t3 where t1.id = t2.id and t2.id = t3.id",
  )

  agree("a CTE, a derived table, and a subquery")(
    "with c as (select t2.v, t1.id from t1 join t2 on t1.id = t2.id) select id, v from c",
    "with t9 as (select id, v from t2) select t9.v from t1 join t9 on t1.id = t9.id",
    "select x.v from (select t2.v from t1 join t2 on t1.id = t2.id) x",
    "select d.v from t1 join (select id, v from t2) d on t1.id = d.id",
    "select t1.v from t1 where exists (select 1 from t2 where t2.id = t1.id)",
    "select t1.v from t1 where not exists (select 1 from t2 where t2.id = t1.id)",
    "select t1.id from t1 where t1.v > (select min(t3.v) from t3 where t3.id = t1.id)",
    "select t1.id from t1 join t2 on t1.id = t2.id where t2.v in (select v from t3)",
  )

  agree("DISTINCT and UNION")(
    "select distinct s from t3",
    "select distinct id, s from t3",
    "select distinct t2.s from t1 join t2 on t1.id = t2.id",
    "select distinct t1.s, t2.s as r from t1 join t2 on t1.id = t2.id",
    "select s from t1 union select s from t3",
    "select id from t1 union select id from t3",
  )

  "a table that FROM does not have" should "be refused" in {
    List(
      "select t9.id from t1",
      "select id from t1 where t9.v = 1",
      "select t9.id from t1 join t2 on t1.id = t2.id",
      "select t1.id from t1 a",
      "select id from t1 order by t9.id",
      "select t1.s, count(*) as n from t1 group by t1.s order by t9.s",
    ).foreach(sql => refused(sql, "is not in the", tables(9)))
  }

  "a bare name both inputs have" should "be refused" in {
    List(
      "select v from t1 join t2 on t1.id = t2.id",
      "select t1.id from t1 join t2 on t1.id = t2.id where v = 1",
      "select t1.id from t1 join t2 on t1.id = t2.id order by v",
      "select s, count(*) as n from t1 join t2 on t1.id = t2.id group by s",
    ).foreach(sql => refused(sql, "on both sides of the join", tables(9)))
  }
