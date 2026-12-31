package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1187: scalar subqueries, `IN` and `EXISTS` subqueries inside `HAVING`, correlated and
 * uncorrelated, with NULL aggregates and empty inputs, through [[SqlQueryCheck.agreePaths]]
 * against the DuckDB oracle. Uncorrelated scalar subqueries agree, including a NULL aggregate on
 * the right-hand side; correlated subqueries, `IN` and `EXISTS` in `HAVING` are refused by name,
 * as is referring to a select alias in `HAVING`. Scalar subqueries in `WHERE` and select lists are
 * covered by 1034; grouped scalar subqueries by 1041.
 */
final class TestHavingSubqueries1187 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "n",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Null,
            Cell.Int32(20),
            Cell.Int32(-5),
            Cell.Int32(0),
            Cell.Int32(100),
            Cell.Int32(20),
          ),
        ),
        input(
          "g",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("a"),
            Cell.Utf8("b"),
            Cell.Utf8("a"),
            Cell.Utf8("b"),
            Cell.Utf8("c"),
            Cell.Utf8("a"),
            Cell.Utf8("b"),
            Cell.Utf8("c"),
          ),
        ),
      ),
      2,
    ),
    "other" -> DatasetPlans.ofColumns(
      Vector(
        input("ok", ColumnKind.Int32, Vector(Cell.Int32(20), Cell.Int32(30), Cell.Int32(99))),
        input("og", ColumnKind.Utf8, Vector(Cell.Utf8("a"), Cell.Utf8("zz"), Cell.Utf8("b"))),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty[Cell]),
        input("n", ColumnKind.Int32, Vector.empty[Cell]),
        input("g", ColumnKind.Utf8, Vector.empty[Cell]),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, rows, tables)

  "uncorrelated scalar subqueries in HAVING" should "match DuckDB" in {
    agree(
      "select g, count(*) as c from t group by g having count(*) >= (select count(*) from other) order by g",
      List(Vector(Cell.Utf8("a"), Cell.Int64(3L)), Vector(Cell.Utf8("b"), Cell.Int64(3L))),
    )
    agree(
      "select g, count(*) as c from t group by g having count(*) > (select count(*) from other) order by g",
      List.empty,
    )
    agree(
      "select g, count(*) as c from t group by g having count(*) = (select count(*) from t) order by g",
      List.empty,
    )
    agree(
      "select g, sum(n) as tot from t group by g having sum(n) > (select avg(n) from t) order by g",
      List(Vector(Cell.Utf8("b"), Cell.Int64(140L))),
    )
    agree(
      "select g, sum(n) as tot from t group by g having sum(n) > (select sum(n) from t where n < 0) order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(10L)),
        Vector(Cell.Utf8("b"), Cell.Int64(140L)),
        Vector(Cell.Utf8("c"), Cell.Int64(15L)),
      ),
    )
    // A NULL right-hand side makes every comparison unknown, so no group survives.
    agree(
      "select g, sum(n) as tot from t group by g having sum(n) > (select sum(n) from t where n > 1000) order by g",
      List.empty,
    )
    agree(
      "select g, count(*) as c from empty group by g having count(*) > (select count(*) from other) order by g",
      List.empty,
    )
  }

  "correlated subqueries in HAVING" should "be refused by name" in {
    // DuckDB returns a, b and c (each group's sum exceeds its own average).
    refusedAtCollect(
      "select g, sum(n) as tot from t group by g having sum(n) > (select avg(n) from t t2 where t2.g = t.g) order by g",
      "a correlated subquery is not supported",
      tables,
    )
  }

  "IN and EXISTS in HAVING" should "be refused by name" in {
    /* DuckDB: the first two return no rows (no count matches 20/30/99); the rest return a, b (or
     * c). */
    refusedAtCollect(
      "select g, count(*) as c from t group by g having count(*) in (select ok from other) order by g",
      "IN is not supported",
      tables,
    )
    refusedAtCollect(
      "select g, count(*) as c from t group by g having count(*) in (1, 2, 3) order by g",
      "IN is not supported",
      tables,
    )
    refusedAtCollect(
      "select g, count(*) as c from t group by g having exists (select 1 from other where other.og = t.g) order by g",
      "EXISTS is not supported",
      tables,
    )
    refusedAtCollect(
      "select g, count(*) as c from t group by g having exists (select 1 from other) order by g",
      "EXISTS is not supported",
      tables,
    )
    refusedAtCollect(
      "select g, count(*) as c from t group by g having not exists (select 1 from other where other.og = t.g) order by g",
      "EXISTS is not supported",
      tables,
    )
  }

  "a select alias in HAVING" should "be refused by name" in {
    refusedAtCollect(
      "select g, sum(n) as tot from t group by g having tot > (select sum(ok) from other) order by g",
      "that SQL syntax is not supported",
      tables,
    )
  }
