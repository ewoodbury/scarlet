package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1592, part 3: ORDER BY any expression over selected columns, unselected columns,
 * aliases in expressions, and grouped keys or aggregates, without exposing the hidden sort key.
 */
final class TestOrderExpressions1592 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.ints("k", Array(2, 1, 2, 1, 3, 3, 1, 2)),
      WideInput.nullableInts(
        "v",
        Array(30, 10, 20, 0, 20, 10, 0, 30),
        Array(true, true, true, false, true, true, false, true),
      ),
      WideInput.nullableStrings(
        "s",
        Array("b", "a", "aa", "", "c", "a", "", "b"),
        Array(true, true, true, true, true, true, false, true),
      ),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.ints("k", Array.empty[Int]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableStrings("s", Array.empty[String], Array.empty[Boolean]),
    ),
    1,
  )

  private val rows = 131073
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(rows)(identity)),
      WideInput.ints("k", Array.tabulate(rows)(i => i % 7)),
      WideInput.nullableInts(
        "v",
        Array.tabulate(rows)(i => i % 37),
        Array.tabulate(rows)(i => i % 23 != 0),
      ),
      WideInput.nullableStrings(
        "s",
        Array.tabulate(rows)(i => (i % 5).toString),
        Array.tabulate(rows)(i => i % 29 != 0),
      ),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("t" -> t, "empty" -> empty, "big" -> big)

  private def agree(sql: String): Unit =
    val _ = withClue(sql)(duckPaths(sql, tables))

  "ORDER BY a function or computed expression" should "agree with DuckDB" in {
    Vector(
      "select s from t order by length(s)",
      "select id from t order by length(s), id",
      "select id from t order by upper(s), id",
      "select id from t order by lower(s) desc, id",
      "select id from t order by trim(s), id",
      "select id, s from t order by substring(s, 1, 1), id",
      "select id, s from t order by s || '!', id",
      "select id, v from t order by coalesce(v, -1), id",
      "select id, v from t order by cast(v as varchar), id",
      "select id, v from t order by v % 7, id",
      "select id, v from t order by case when v > 20 then 0 when v is null then 1 else 2 end, id",
      "select id, v from t order by not (v > 20), id",
      "select id, v from t order by length(upper(s)), id",
      "select * from t order by length(s), id",
      "select id from t order by length(s) desc nulls first, id",
      "select id, v from t order by v + id",
    ).foreach(agree)
  }

  "ORDER BY an expression using a select alias" should "agree with DuckDB" in {
    Vector(
      "select id, v as w from t order by w + 1, id",
      "select id, v as w from t order by w % 7, id",
      "select id, v * 2 as w from t order by w + 1, id",
      "select id, s as x from t order by length(x), id",
      "select id, v + 1 as w from t order by cast(w as varchar), id",
      "select id, upper(s) as x from t order by x || '!', id",
      "select id, v as k from t order by k + 1, id",
      "select id, v as k from t order by k, id",
      "select id, v as w from t order by w desc, id",
    ).foreach(agree)
  }

  "ORDER BY an expression in a grouped query" should "agree with DuckDB" in {
    Vector(
      "select k, count(*) as c from t group by k order by c + 1, k",
      "select k, count(*) as c from t group by k order by count(*) + 1, k",
      "select k, max(s) as ms from t group by k order by length(ms), k",
      "select k, max(s) as ms from t group by k order by upper(ms) desc, k",
      "select k, max(s) as ms from t group by k order by ms || '!', k",
      "select k, sum(v) as total from t group by k order by cast(total as varchar), k",
      "select k, sum(v) as total from t group by k order by total % 7, k",
      "select k, count(*) from t group by k order by k % 2, k",
      "select k, count(*) from t group by k order by max(v) - min(v), k",
      "select k, count(*) from t group by k order by max(s), k",
      "select k from t group by k order by sum(v) desc, k",
      "select k from t group by k order by max(s), k",
      "select count(*) from t group by k order by k",
      "select count(*) from t group by k order by sum(v), k",
      "select k, count(distinct v) as d from t group by k order by d + 1, k",
      "select k, count(*) as c from t group by k having count(*) > 1 order by count(*) + 1 desc, k",
      "select k, max(s) from t group by k order by length(max(s)) desc, k",
      "select k, sum(v) as s from t group by k order by sum(v) % 7, k",
    ).foreach(agree)
  }

  "ORDER BY over DISTINCT output" should "work when the key is in the select list" in {
    Vector(
      "select distinct v as w from t order by w + 1",
      "select distinct v from t order by v + 1",
      "select distinct k, v from t order by k % 2, v, k",
    ).foreach(agree)
  }

  "ORDER BY an extra expression" should "not expose the hidden column" in {
    def fields(sql: String): List[Vector[String]] =
      Sql.run(sql, tables) match
        case QueryResult.Rows(result) => result.collect().toList.map(_.fields.map(_.name))
        case other => fail(s"expected rows for $sql, got $other")
    fields("select id from t order by length(s), v").distinct shouldBe
      List(Vector("id"))
    fields(
      "select k, count(*) as c from t group by k order by length(max(s)), sum(v)",
    ).distinct shouldBe
      List(Vector("k", "c"))
    fields("select * from t order by length(s), v").distinct shouldBe
      List(Vector("id", "k", "v", "s"))
    fields("select id, v as w from t order by w + 1, k").distinct shouldBe
      List(Vector("id", "w"))
  }

  it should "agree with DuckDB on empty and large inputs" in {
    Vector(
      "select id from empty order by length(s), v",
      "select k from empty group by k order by max(s)",
      "select id from big order by length(s), v % 7 desc, id limit 20",
      "select id, k * 3 as kk from big order by kk + v % 5, id limit 20",
      "select k, count(*) as c from big group by k order by length(max(s)), c desc, k limit 10",
    ).foreach(agree)
  }

  "an invalid ORDER BY expression" should "still be refused" in {
    refused("select k from t order by sum(v)", "ORDER BY", tables)
    refused("select k from t group by k order by v", "ORDER BY", tables)
    refused("select distinct id from t order by length(s)", "ORDER BY", tables)
  }
