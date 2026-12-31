package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1298: conditional expressions (CASE, COALESCE, NULLIF) feeding chained CTEs and set
 * operations. Every query is checked on all paths and against the DuckDB oracle with
 * [[SqlQueryCheck.duckPaths]]. Shapes that Scarlet cannot answer are pinned as pending with
 * DuckDB's expected result noted in the Results on the assignment.
 */
final class TestDifferentialCteConditionalSetops1298 extends AnyFlatSpec with SqlQueryCheck:

  private val a: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array(1, 2, 0, 3, 1), Array(true, true, false, true, true)),
      WideInput.nullableStrings(
        "s",
        Array("alpha", "beta", "gamma", "delta", "alpha"),
        Array(true, true, false, true, true),
      ),
      WideInput.decimals("d", 4, 1, Array(70L, 20L, 60L, 0L, 50L)),
    ),
    1,
  )

  private val b: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array(1, 1, 0, 4), Array(true, true, false, true)),
      WideInput.nullableStrings(
        "s",
        Array("alpha", "beta", "gamma", "epsilon"),
        Array(true, true, false, true),
      ),
      WideInput.decimals("d", 4, 1, Array(70L, 20L, 60L, 40L)),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableStrings("s", Array.empty[String], Array.empty[Boolean]),
      WideInput.decimals("d", 4, 1, Array.empty[Long]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("a" -> a, "b" -> b, "empty" -> empty)

  "a CASE CTE filtered then EXCEPTed" should "match DuckDB" in {
    duckPaths(
      "with c1 as (select case when k is null then 0 else k end as kk from a), " +
        "c2 as (select kk from c1 where kk > 1), " +
        "r as (select kk from c2 except select kk from c1 where kk <= 1) " +
        "select kk from r order by kk",
      input,
    )
  }

  "an INTERSECT over COALESCE results" should "match DuckDB" in {
    duckPaths(
      "with x as (select coalesce(k, 99) as kk from a), " +
        "y as (select coalesce(k, 99) as kk from b), " +
        "r as (select kk from x intersect select kk from y) " +
        "select kk from r order by kk",
      input,
    )
  }

  "a UNION over NULLIF results" should "match DuckDB" in {
    duckPaths(
      "with r as (select nullif(k, 2) as kk from a union select nullif(k, 2) as kk from b) " +
        "select kk from r order by kk",
      input,
    )
  }

  "a UNION over NULLIF results with swapped arms" should "match DuckDB" in {
    duckPaths(
      "with r as (select nullif(k, 2) as kk from b union select nullif(k, 2) as kk from a) " +
        "select kk from r order by kk",
      input,
    )
  }

  "a UNION ALL over CASE results followed by COUNT" should "match DuckDB" in {
    duckPaths(
      "with r as (select case when k is null then 0 else k end as kk from a union all " +
        "select case when k is null then 0 else k end as kk from b) " +
        "select kk, count(*) from r group by kk order by kk",
      input,
    )
  }

  "a UNION over CASE decimals" should "match DuckDB" in {
    duckPaths(
      "with r as (select case when d is null then 0 else d end as dd from a union " +
        "select case when d is null then 0 else d end as dd from b) " +
        "select dd from r order by dd",
      input,
    )
  }

  "a UNION over conditional text" should "match DuckDB" in {
    duckPaths(
      "with r as (select upper(coalesce(s, 'x')) as ss from a union " +
        "select upper(coalesce(s, 'x')) as ss from b) select ss from r order by ss",
      input,
    )
  }

  "an EXCEPT over conditional text" should "match DuckDB" in {
    duckPaths(
      "with r as (select case when s is null then 'missing' else s end as ss from a except " +
        "select case when s is null then 'missing' else s end as ss from b) " +
        "select ss from r order by ss",
      input,
    )
  }

  "a NULLIF UNION ALL grouped by the result" should "match DuckDB" in {
    duckPaths(
      "with r as (select nullif(k, 1) as kk from a union all select nullif(k, 1) as kk from b) " +
        "select kk, count(*) from r group by kk order by kk",
      input,
    )
  }

  "a set operation over an empty table" should "match DuckDB" in {
    duckPaths(
      "with r as (select k from empty union select k from a) select k from r order by k",
      input,
    )
  }

  "an INTERSECT over CASE results with swapped arms" should "match DuckDB" in {
    duckPaths(
      "with x as (select case when k is null then 0 else k end as kk from b), " +
        "y as (select case when k is null then 0 else k end as kk from a), " +
        "r as (select kk from x intersect select kk from y) " +
        "select kk from r order by kk",
      input,
    )
  }

  "a CASE CTE chained into a second CASE CTE" should "match DuckDB" in {
    duckPaths(
      "with c1 as (select case when k is null then 0 else k end as kk from a), " +
        "c2 as (select case when kk = 0 then -1 else kk end as kk2 from c1), " +
        "r as (select kk2 from c2 except select kk2 from c2 where kk2 < 0) " +
        "select kk2 from r order by kk2",
      input,
    )
  }
