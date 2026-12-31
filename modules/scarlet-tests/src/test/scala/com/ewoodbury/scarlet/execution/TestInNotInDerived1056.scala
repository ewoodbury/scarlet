package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Single-key `IN` / `NOT IN` subqueries whose inner side is a CTE or a `GROUP BY` result, with
 * NULLs on either side, empty inner sides, duplicates, and `OR` / `AND` combinations, verified
 * with [[SqlQueryCheck.agreePaths]] against DuckDB. Three-valued logic: a NULL anywhere in the
 * inner side makes `NOT IN` unknown for every non-match, and a NULL outer value matches nothing. A
 * derived table nested directly inside the subquery (`in (select k from (select ...) d)`) opens
 * through [[SqlDerived]] in `SqlSubquery.open`, with the alias as the only qualifier. The grouped
 * string derived table stays refused in `SqlFrom.requireJoinKey`, like the equivalent CTE.
 */
final class TestInNotInDerived1056 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def ids(values: Int*): List[Vector[Cell]] = values.map(v => Vector(Cell.Int32(v))).toList

  private val o: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
      input(
        "k",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Null,
          Cell.Int32(3),
          Cell.Int32(2),
          Cell.Int32(4),
          Cell.Null,
          Cell.Int32(5),
        ),
      ),
      input(
        "v",
        ColumnKind.Int64,
        Vector(
          Cell.Int64(10),
          Cell.Int64(20),
          Cell.Int64(40),
          Cell.Int64(5),
          Cell.Int64(30),
          Cell.Int64(45),
          Cell.Int64(50),
          Cell.Int64(15),
        ),
      ),
    ),
    2,
  )

  private val s: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "k",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(2),
          Cell.Int32(3),
          Cell.Null,
          Cell.Int32(2),
          Cell.Int32(4),
          Cell.Int32(6),
        ),
      ),
      input(
        "v",
        ColumnKind.Int64,
        Vector(
          Cell.Int64(20),
          Cell.Int64(5),
          Cell.Int64(30),
          Cell.Int64(25),
          Cell.Int64(10),
          Cell.Int64(40),
        ),
      ),
    ),
    2,
  )

  private val n: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(input("k", ColumnKind.Int32, Vector(Cell.Null, Cell.Null))),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array.empty[Int]),
      WideInput.ints("v", Array.empty[Int]),
    ),
    1,
  )

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5).map(Cell.Int32.apply)),
      input(
        "label",
        ColumnKind.Utf8,
        Vector(
          Cell.Utf8("apple"),
          Cell.Utf8("banana"),
          Cell.Null,
          Cell.Utf8("cherry"),
          Cell.Utf8("apple"),
        ),
      ),
    ),
    2,
  )

  private val s2: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "label",
        ColumnKind.Utf8,
        Vector(
          Cell.Utf8("apple"),
          Cell.Utf8("banana"),
          Cell.Null,
          Cell.Utf8("apple"),
          Cell.Utf8("cherry"),
        ),
      ),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("o" -> o, "s" -> s, "n" -> n, "empty" -> empty, "t" -> t, "s2" -> s2)

  "IN over a grouped CTE" should "match distinct keys, nulls match nothing" in {
    agreePaths(
      "with d as (select k, count(*) as c from s group by k) " +
        "select id from o where k in (select k from d) order by id",
      ids(2, 4, 5, 6),
      tables,
    )
  }

  "NOT IN over a grouped CTE with a null key" should "give no rows" in {
    // The inner set is {2, 3, 4, 6, null}: every non-match is unknown, nulls unknown.
    agreePaths(
      "with d as (select k, count(*) as c from s group by k) " +
        "select id from o where k not in (select k from d) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "IN over a filtered CTE" should "keep only keys above the filter" in {
    // Inner set is {2, null, 6} (v > 15).
    agreePaths(
      "with f as (select k, v from s where v > 15) " +
        "select id from o where k in (select k from f) order by id",
      ids(2, 5),
      tables,
    )
  }

  "NOT IN over a null-free filtered CTE" should "keep non-matching non-null keys" in {
    // Inner set is {2, 6} (v > 15 and k is not null).
    agreePaths(
      "with f as (select k, v from s where v > 15 and k is not null) " +
        "select id from o where k not in (select k from f) order by id",
      ids(1, 4, 6, 8),
      tables,
    )
  }

  "IN over an empty CTE" should "give no rows" in {
    agreePaths(
      "with f as (select k, v from s where v > 1000) " +
        "select id from o where k in (select k from f) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "NOT IN over an empty CTE" should "keep every outer row" in {
    // An empty inner set makes `k in (empty)` false for every key, so `not in` is true for
    // every outer row, including the two null-k rows (ids 3, 7). DuckDB agrees: all 8 ids.
    agreePaths(
      "with f as (select k, v from s where v > 1000) " +
        "select id from o where k not in (select k from f) order by id",
      ids(1, 2, 3, 4, 5, 6, 7, 8),
      tables,
    )
  }

  "IN over a HAVING-filtered grouped CTE" should "match the duplicated key only" in {
    // Only k = 2 has count > 1.
    agreePaths(
      "with d as (select k, count(*) as c from s group by k) " +
        "select id from o where k in (select k from d where d.c > 1) order by id",
      ids(2, 5),
      tables,
    )
  }

  "NOT IN over a HAVING-filtered grouped CTE" should "keep non-matching non-null keys" in {
    agreePaths(
      "with d as (select k, count(*) as c from s group by k) " +
        "select id from o where k not in (select k from d where d.c > 1) order by id",
      ids(1, 4, 6, 8),
      tables,
    )
  }

  "IN over a shifted-key subquery" should "match the shifted values" in {
    // Inner set is {3, 4, 5, 7, null} (k + 1).
    agreePaths(
      "select id from o where k in (select k + 1 as kk from s) order by id",
      ids(4, 6, 8),
      tables,
    )
  }

  "IN over a filtered CTE OR a filter" should "stay refused, in SqlIn.asBool" in {
    // DuckDB returns ids 2, 3, 5, 6, 7 (IN true for k = 2; v > 35 rescues 3, 6, 7). SqlIn.asBool
    // refuses an IN subquery used as a boolean inside OR.
    refused(
      "with f as (select k, v from s where v > 15) " +
        "select id from o where k in (select k from f) or v > 35 order by id",
      "a parenthesized query is not supported",
      tables,
    )
  }

  "IN over a filtered CTE AND a filter" should "keep only both-true rows" in {
    agreePaths(
      "with f as (select k, v from s where v > 15) " +
        "select id from o where k in (select k from f) and v >= 20 order by id",
      ids(2, 5),
      tables,
    )
  }

  "NOT IN over a filtered CTE OR an id" should "stay refused, in SqlIn.asBool" in {
    // DuckDB returns ids 1, 3, 4, 6, 8.
    refused(
      "with f as (select k, v from s where v > 15 and k is not null) " +
        "select id from o where k not in (select k from f) or id = 3 order by id",
      "a parenthesized query is not supported",
      tables,
    )
  }

  "IN over an all-null CTE" should "give no rows" in {
    agreePaths(
      "with d as (select k from n) select id from o where k in (select k from d) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "NOT IN over an all-null CTE" should "give no rows" in {
    agreePaths(
      "with d as (select k from n) select id from o where k not in (select k from d) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "IN over an empty-table subquery" should "give no rows" in {
    agreePaths(
      "select id from o where k in (select k from empty) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "NOT IN over an empty-table subquery" should "keep every outer row" in {
    // As with the empty CTE: `not in` over an empty inner set is true for every outer row,
    // including the two null-k rows (ids 3, 7). DuckDB agrees: all 8 ids.
    agreePaths(
      "select id from o where k not in (select k from empty) order by id",
      ids(1, 2, 3, 4, 5, 6, 7, 8),
      tables,
    )
  }

  "NOT IN over an empty derived table nested in the subquery" should "keep every outer row" in {
    // Inner set is empty (v > 1000): keep every outer row, including the null-k rows.
    agreePaths(
      "select id from o where k not in (select k from (select k, v from s where v > 1000) f) " +
        "order by id",
      ids(1, 2, 3, 4, 5, 6, 7, 8),
      tables,
    )
  }

  "IN over a grouped string CTE" should "stay refused, in SqlFrom.requireJoinKey" in {
    // DuckDB returns ids 1, 5. SqlSubquery.requireKey takes no Utf8 join key.
    refused(
      "with d as (select label, count(*) as c from s2 group by label) " +
        "select id from t where label in (select label from d where d.c > 1) order by id",
      "a join key must be an int",
      tables,
    )
  }

  "NOT IN over a grouped string CTE" should "stay refused, in SqlFrom.requireJoinKey" in {
    // DuckDB returns ids 2, 4.
    refused(
      "with d as (select label, count(*) as c from s2 group by label) " +
        "select id from t where label not in (select label from d where d.c > 1) order by id",
      "a join key must be an int",
      tables,
    )
  }

  "IN over a derived table nested in the subquery" should "match distinct keys, nulls match nothing" in {
    agreePaths(
      "select id from o where k in (select k from (select k, count(*) as c from s group by k) d) " +
        "order by id",
      ids(2, 4, 5, 6),
      tables,
    )
  }

  "IN over a filtered derived table nested in the subquery" should "keep only keys above the filter" in {
    // Inner set is {2, null, 6} (v > 15).
    agreePaths(
      "select id from o where k in (select k from (select k, v from s where v > 15) f) order by id",
      ids(2, 5),
      tables,
    )
  }

  "NOT IN over a filtered derived table nested in the subquery with a null key" should "give no rows" in {
    // The inner set is {2, null, 6}: every non-match is unknown, nulls unknown.
    agreePaths(
      "select id from o where k not in (select k from (select k, v from s where v > 15) f) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "NOT IN over a null-free filtered derived table nested in the subquery" should "keep non-matching non-null keys" in {
    // Inner set is {2, 6} (v > 15 and k is not null).
    agreePaths(
      "select id from o where k not in (select k from (select k, v from s where v > 15 and k is not null) f) order by id",
      ids(1, 4, 6, 8),
      tables,
    )
  }

  "IN over an empty derived table nested in the subquery" should "give no rows" in {
    agreePaths(
      "select id from o where k in (select k from (select k, v from s where v > 1000) f) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "IN over a derived table over a CTE nested in the subquery" should "read the CTE through the derived table" in {
    // The CTE is {2, null, 6} (v > 15); the derived table passes k through.
    agreePaths(
      "with f as (select k, v from s where v > 15) " +
        "select id from o where k in (select k from (select k from f) g) order by id",
      ids(2, 5),
      tables,
    )
  }

  "IN over a derived table with a column alias list nested in the subquery" should "read the renamed columns" in {
    agreePaths(
      "select id from o where k in (select kk from (select k, v from s where v > 15) f(kk, vv)) " +
        "order by id",
      ids(2, 5),
      tables,
    )
  }

  "IN over a derived table whose alias hides a registered table" should "read the derived table, not the table" in {
    agreePaths(
      "select id from o where k in (select k from (select k, v from s where v > 15) s) order by id",
      ids(2, 5),
      tables,
    )
  }

  "IN over a derived table nested in the subquery that reads an outer column" should "stay refused" in {
    // The derived body binds on its own; an outer column in it names the column.
    refused(
      "select id from o where k in (select k from (select k from s where v > o.v) f) order by id",
      "column o.v is not in the tables of the query",
      tables,
    )
  }

  "IN over a grouped string derived table nested in the subquery" should "stay refused, in SqlFrom.requireJoinKey" in {
    // DuckDB returns ids 1, 5. The derived table opens, but requireKey takes no Utf8 join key.
    refused(
      "select id from t where label in " +
        "(select label from (select label, count(*) as c from s2 group by label) d where d.c > 1) " +
        "order by id",
      "a join key must be an int",
      tables,
    )
  }
