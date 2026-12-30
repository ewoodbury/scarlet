package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1122: `EXISTS`, `NOT EXISTS`, `IN (subquery)` and `NOT IN (subquery)` in the select
 * list and inside `CASE`, correlated and uncorrelated, with `NULL` keys in the subquery result and
 * empty subqueries. `EXISTS`/`IN` in `WHERE` were covered in 994/802; every select-list form is
 * refused by name: `SqlExpr.side` throws `EXISTS is not supported` and `SqlIn.asBool`/`SqlDerived`
 * throw `a parenthesized query is not supported`. DuckDB's answers are recorded in each pin.
 */
final class TestSubqueriesInSelectList1122 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val o: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableInts(
        "k",
        Array(1, 1, 2, 2, 3, 0, 4, 1),
        Array(true, true, true, true, true, false, true, true),
      ),
    ),
    2,
  )

  private val d: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 1, 1, 2, 2, 3)),
      WideInput.ints("x", Array(10, 20, 30, 4, 8, 100)),
    ),
    2,
  )

  private val e: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray)),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("o" -> o, "d" -> d, "e" -> e)

  private def exists(sql: String): Unit = refused(sql, "EXISTS is not supported", tables)

  private def inSubquery(sql: String): Unit =
    refused(sql, "a parenthesized query is not supported", tables)

  "a correlated exists in the select list" should "stay refused: DuckDB returns true, true, true, true, true, null, false, true" in {
    exists("select id, exists (select 1 from d where d.k = o.k) from o order by id")
  }

  "a correlated not exists in the select list" should "stay refused: DuckDB returns false x5, null, true, false" in {
    exists("select id, not exists (select 1 from d where d.k = o.k) from o order by id")
  }

  "an in subquery in the select list" should "stay refused: DuckDB returns true x5, null, false, true" in {
    inSubquery("select id, o.k in (select k from d) from o order by id")
  }

  "a not in subquery in the select list" should "stay refused: DuckDB returns false x5, null, true, false" in {
    inSubquery("select id, o.k not in (select k from d) from o order by id")
  }

  "an exists inside case" should "stay refused: DuckDB returns y, y, y, y, y, n, n, y" in {
    exists(
      "select id, case when exists (select 1 from d where d.k = o.k) then 'y' else 'n' end from o order by id",
    )
  }

  "an in subquery inside case" should "stay refused: DuckDB returns y, y, y, y, y, n, n, y" in {
    inSubquery(
      "select id, case when o.k in (select k from d) then 'y' else 'n' end from o order by id",
    )
  }

  "an uncorrelated exists in the select list" should "stay refused: DuckDB returns true for every row" in {
    exists("select id, exists (select 1 from d) from o order by id")
  }

  "an in subquery over an empty table" should "stay refused: DuckDB returns false for every row, null included" in {
    inSubquery("select id, o.k in (select k from e) from o order by id")
  }

  "a not in subquery over an empty table" should "stay refused: DuckDB returns true for every row, null included" in {
    inSubquery("select id, o.k not in (select k from e) from o order by id")
  }

  "a correlated exists with a filter" should "stay refused: DuckDB returns true, true, false, false, true, null, false, true" in {
    exists("select id, exists (select 1 from d where d.k = o.k and d.x > 25) from o order by id")
  }

  "an in subquery with a filter" should "stay refused: DuckDB returns true, true, false, false, true, null, false, true" in {
    inSubquery("select id, o.k in (select k from d where d.x > 25) from o order by id")
  }

  "an in subquery inside a nested case" should "stay refused: DuckDB returns 1, 1, 1, 1, 1, 0, 4, 1" in {
    inSubquery(
      "select id, case when o.k in (select k from d) then 1 when o.k = 4 then 4 else 0 end from o order by id",
    )
  }

  "an uncorrelated exists with a filter" should "stay refused: DuckDB returns true x5, null, true, true" in {
    exists("select id, exists (select 1 from d where d.x > o.k) from o order by id")
  }

  "a not exists with a filter" should "stay refused: DuckDB returns false, false, true, true, false, null, true, false" in {
    exists(
      "select id, not exists (select 1 from d where d.k = o.k and d.x > 25) from o order by id",
    )
  }

  "an in subquery with a low filter" should "stay refused: DuckDB returns false, false, true, true, false, null, false, false" in {
    inSubquery("select id, o.k in (select k from d where d.x < 10) from o order by id")
  }
