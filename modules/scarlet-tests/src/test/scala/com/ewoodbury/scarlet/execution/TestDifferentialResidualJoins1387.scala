package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1387: joins with an equi key plus a residual condition, and self-joins, against the
 * DuckDB oracle through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and
 * DuckDB). Residuals in `ON` versus `WHERE` differ for LEFT joins; `NULL` keys and `NULL` residual
 * values drop rows on the inner side and NULL-extend them on the left side.
 *
 * Fixtures: `a(id, k, x, flag)`: (1, 1, 10, true), (2, 1, 20, false), (3, 2, 30, true), (4, NULL,
 * 40, true), (5, 1, NULL, true), (6, 3, 5, false); `b(k, y, g)`: (1, 15, true), (1, 25, false),
 * (1, 30, true), (2, 10, true), (NULL, 99, true).
 */
final class TestDifferentialResidualJoins1387 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6).map(Cell.Int32.apply)),
        input(
          "k",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(1),
            Cell.Int32(1),
            Cell.Int32(2),
            Cell.Null,
            Cell.Int32(1),
            Cell.Int32(3),
          ),
        ),
        input(
          "x",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Int32(30),
            Cell.Int32(40),
            Cell.Null,
            Cell.Int32(5),
          ),
        ),
        input(
          "flag",
          ColumnKind.Bool,
          Vector(
            Cell.Bool(true),
            Cell.Bool(false),
            Cell.Bool(true),
            Cell.Bool(true),
            Cell.Bool(true),
            Cell.Bool(false),
          ),
        ),
      ),
      1,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(1), Cell.Int32(2), Cell.Null),
        ),
        input(
          "y",
          ColumnKind.Int32,
          Vector(Cell.Int32(15), Cell.Int32(25), Cell.Int32(30), Cell.Int32(10), Cell.Int32(99)),
        ),
        input(
          "g",
          ColumnKind.Bool,
          Vector(
            Cell.Bool(true),
            Cell.Bool(false),
            Cell.Bool(true),
            Cell.Bool(true),
            Cell.Bool(true),
          ),
        ),
      ),
      1,
    ),
  )

  private def agree(sql: String, expected: List[Vector[Cell]]): Unit =
    agreePaths(sql, expected, tables)

  private def pairs(rows: (Int, Int)*): List[Vector[Cell]] =
    rows.map((left, right) => Vector(Cell.Int32(left), Cell.Int32(right))).toList

  "an inner join with a < residual in ON" should "agree" in {
    // Finding: any residual in an ON clause is refused with "JOIN is not supported"
    // (SqlFrom narrow); DuckDB returns (1,15), (1,25), (1,30), (2,25), (2,30).
    pending
    agree(
      "select a.id, b.y from a join b on a.k = b.k and a.x < b.y order by a.id, b.y",
      pairs((1, 15), (1, 25), (1, 30), (2, 25), (2, 30)),
    )
  }

  "the same residual in WHERE" should "agree for an inner join" in {
    agree(
      "select a.id, b.y from a join b on a.k = b.k where a.x < b.y order by a.id, b.y",
      pairs((1, 15), (1, 25), (1, 30), (2, 25), (2, 30)),
    )
  }

  "a LEFT join with a < residual in ON" should "NULL-extend unmatched left rows" in {
    // Finding: refused with "JOIN is not supported"; DuckDB NULL-extends ids 3, 4, 5, 6.
    pending
    agree(
      "select a.id, b.y from a left join b on a.k = b.k and a.x < b.y order by a.id, b.y nulls last",
      pairs((1, 15), (1, 25), (1, 30), (2, 25), (2, 30)) ++ List(
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
    )
  }

  "a LEFT join with the residual in WHERE" should "drop unmatched left rows" in {
    agree(
      "select a.id, b.y from a left join b on a.k = b.k where a.x < b.y order by a.id, b.y",
      pairs((1, 15), (1, 25), (1, 30), (2, 25), (2, 30)),
    )
  }

  "a <> residual" should "agree" in {
    // Finding: refused with "JOIN is not supported"; DuckDB returns
    // (1,15), (1,25), (1,30), (2,15), (2,30), (3,10).
    pending
    agree(
      "select a.id, b.y from a join b on a.k = b.k and a.x <> b.y order by a.id, b.y",
      pairs((1, 15), (1, 25), (1, 30), (2, 15), (2, 30), (3, 10)),
    )
  }

  "a BETWEEN residual" should "agree" in {
    // Finding: refused with "JOIN is not supported"; DuckDB returns
    // (1,15), (1,25), (1,30), (2,25), (2,30).
    pending
    agree(
      "select a.id, b.y from a join b on a.k = b.k and b.y between a.x and 30 order by a.id, b.y",
      pairs((1, 15), (1, 25), (1, 30), (2, 25), (2, 30)),
    )
  }

  "an OR residual" should "agree" in {
    // Finding: refused with "JOIN is not supported"; DuckDB returns
    // (1,15), (1,25), (1,30), (2,25), (2,30), (3,10).
    pending
    agree(
      "select a.id, b.y from a join b on a.k = b.k and (b.y > a.x or b.y = 10) order by a.id, b.y",
      pairs((1, 15), (1, 25), (1, 30), (2, 25), (2, 30), (3, 10)),
    )
  }

  "a one-sided condition in ON" should "agree" in {
    // Finding: refused with "JOIN is not supported"; DuckDB returns
    // (1,15), (1,30), (2,15), (2,30), (3,10).
    pending
    agree(
      "select a.id, b.y from a join b on a.k = b.k and b.g order by a.id, b.y",
      pairs((1, 15), (1, 30), (2, 15), (2, 30), (3, 10)),
    )
  }

  "a one-sided condition in WHERE" should "agree for an inner join" in {
    // Finding: a boolean-column comparison against the right table is refused with
    // "that SQL syntax is not supported" (the bare-column form `where b.g` with
    // "a column is not supported"); DuckDB returns (1,15), (1,30), (2,15), (2,30), (3,10).
    pending
    agree(
      "select a.id, b.y from a join b on a.k = b.k where b.g = true order by a.id, b.y",
      pairs((1, 15), (1, 30), (2, 15), (2, 30), (3, 10)),
    )
  }

  "a one-sided condition in ON for a LEFT join" should "keep unmatched left rows" in {
    // Finding: refused with "JOIN is not supported"; DuckDB returns
    // (1,15), (1,30), (2,15), (2,30), (3,10), (5,15), (5,30), (4,NULL), (6,NULL).
    pending
    agree(
      "select a.id, b.y from a left join b on a.k = b.k and b.g order by a.id, b.y nulls last",
      pairs((1, 15), (1, 30), (2, 15), (2, 30), (3, 10), (5, 15), (5, 30)) ++ List(
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
    )
  }

  "a > residual in ON for a LEFT join" should "NULL-extend unmatched left rows" in {
    // Finding: refused with "JOIN is not supported"; DuckDB NULL-extends ids 3, 4 and 6.
    pending
    agree(
      "select a.id, b.y from a left join b on a.k = b.k and b.y > 20 order by a.id, b.y nulls last",
      pairs((1, 25), (1, 30), (2, 25), (2, 30), (5, 25), (5, 30)) ++ List(
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
    )
  }

  "a > residual in WHERE for a LEFT join" should "drop unmatched left rows" in {
    agree(
      "select a.id, b.y from a left join b on a.k = b.k where b.y > 20 order by a.id, b.y",
      pairs((1, 25), (1, 30), (2, 25), (2, 30), (5, 25), (5, 30)),
    )
  }

  "a self-join with a < residual" should "agree" in {
    // Finding: refused with "JOIN is not supported"; DuckDB returns (1, 2).
    pending
    agree(
      "select p.id, q.id from a p join a q on p.k = q.k and p.x < q.x order by p.id, q.id",
      pairs((1, 2)),
    )
  }

  "a self LEFT join with a > residual" should "agree" in {
    // Finding: refused with "JOIN is not supported"; DuckDB returns (1, 2) and
    // NULL-extended ids 2, 3, 4, 5, 6.
    pending
    agree(
      "select p.id, q.id from a p left join a q on p.k = q.k and q.x > p.x order by p.id, q.id nulls last",
      pairs((1, 2)) ++ List(
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
      ),
    )
  }

  "counts per equi key with a residual" should "agree" in {
    // Finding: refused with "JOIN is not supported"; DuckDB returns k=1 with count 5.
    pending
    agree(
      "select a.k, count(*) from a join b on a.k = b.k and a.x < b.y group by a.k order by a.k",
      List(Vector(Cell.Int32(1), Cell.Int64(5L))),
    )
  }

  "counts per left row with a residual in ON" should "agree" in {
    // Finding: refused with "JOIN is not supported"; DuckDB counts 3, 2, 1, 1, 1, 1 per id.
    pending
    agree(
      "select a.id, count(*) from a left join b on a.k = b.k and a.x < b.y group by a.id order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(3L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Int64(1L)),
        Vector(Cell.Int32(6), Cell.Int64(1L)),
      ),
    )
  }
