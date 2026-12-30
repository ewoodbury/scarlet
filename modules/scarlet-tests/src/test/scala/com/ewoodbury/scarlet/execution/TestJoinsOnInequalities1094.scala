package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1094: joins whose `ON` clause combines an equality key with a cross-column
 * inequality, `BETWEEN`, `<>` or `OR` condition, in inner and left joins, with NULLs and
 * duplicates. Every agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off,
 * the row path, and the DuckDB oracle.
 *
 * Only residuals on the left side against a constant agree; every residual naming both sides is
 * pinned as a refusal (`JOIN is not supported`), and a left-only constant residual on a left join
 * is pinned as a refusal (`a left join filter must name the right side`). DuckDB expected rows for
 * the refused shapes are recorded in the assignment's `## Results`.
 */
final class TestJoinsOnInequalities1094 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8, 9).map(Cell.Int32.apply)),
        input(
          "v",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Int32(30),
            Cell.Int32(40),
            Cell.Null,
            Cell.Int32(60),
            Cell.Int32(70),
            Cell.Int32(20),
            Cell.Int32(90),
          ),
        ),
        input(
          "r",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("us"),
            Cell.Utf8("us"),
            Cell.Utf8("eu"),
            Cell.Utf8("eu"),
            Cell.Utf8("ap"),
            Cell.Null,
            Cell.Utf8("us"),
            Cell.Utf8("eu"),
            Cell.Utf8("ap"),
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
          Vector(1, 1, 2, 3, 4, 5, 6, 6, 8, 9, 10).map(Cell.Int32.apply),
        ),
        input(
          "p",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(15),
            Cell.Int32(25),
            Cell.Int32(20),
            Cell.Int32(35),
            Cell.Int32(40),
            Cell.Int32(45),
            Cell.Null,
            Cell.Int32(60),
            Cell.Int32(20),
            Cell.Int32(95),
            Cell.Null,
          ),
        ),
        input(
          "r",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("us"),
            Cell.Utf8("eu"),
            Cell.Utf8("us"),
            Cell.Utf8("eu"),
            Cell.Utf8("eu"),
            Cell.Utf8("ap"),
            Cell.Utf8("us"),
            Cell.Utf8("eu"),
            Cell.Utf8("eu"),
            Cell.Utf8("ap"),
            Cell.Utf8("us"),
          ),
        ),
      ),
      1,
    ),
    "emptyb" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("p", ColumnKind.Int32, Vector.empty),
        input("r", ColumnKind.Utf8, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "an inner join with a left-only inequality residual" should "agree" in {
    agree("select a.k, a.v, b.p from a join b on a.k = b.k and a.v < 30 order by a.k, a.v, b.p")
  }

  "an inner join with a left-only BETWEEN residual" should "agree" in {
    agree(
      "select a.k, a.v, b.p from a join b on a.k = b.k and a.v between 15 and 35 order by a.k, a.v, b.p",
    )
  }

  "an inner join with a cross-column inequality" should "be refused by name" in {
    // DuckDB returns (1,10,15), (1,10,25), (3,30,35), (9,90,95).
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k and a.v < b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k and a.v <= b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k and a.v >= b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k and a.v <> b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "an inner join with a cross-column BETWEEN" should "be refused by name" in {
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k and a.v between 15 and b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k and a.v between a.v and b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "an inner join with a second equality key and an inequality" should "be refused by name" in {
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k and a.r = b.r and a.v < b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "an inner join with an OR of cross-column inequalities" should "be refused by name" in {
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k and (a.v < b.p or a.v > b.p) order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k and a.v > b.p or a.k = b.k and a.v < b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "an inner join with OR between the key and an equality" should "be refused by name" in {
    // DuckDB returns 12 rows, including the (6, 60, NULL) pair matched on the key alone.
    refused(
      "select a.k, a.v, b.p from a join b on a.k = b.k or a.v = b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "a left join with a cross-column inequality" should "be refused by name" in {
    // DuckDB returns (1,10,15), (1,10,25), (2,20,NULL), (3,30,35), (4,40,NULL),
    // (5,NULL,NULL), (6,60,NULL), (7,70,NULL), (8,20,NULL), (9,90,95).
    refused(
      "select a.k, a.v, b.p from a left join b on a.k = b.k and a.v < b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k, a.v, b.p from a left join b on a.k = b.k and a.v <> b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k, a.v, b.p from a left join b on a.k = b.k or a.v = b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "a left join with a left-only constant residual" should "be refused by name" in {
    // DuckDB returns (1,10,15), (1,10,25), (2,20,20), (3,30,NULL), (4,40,NULL),
    // (5,NULL,NULL), (6,60,NULL), (7,70,NULL), (8,20,20), (9,90,NULL).
    refused(
      "select a.k, a.v, b.p from a left join b on a.k = b.k and a.v < 30 order by a.k, a.v, b.p",
      "a left join filter must name the right side",
      tables,
    )
  }

  "a join with no equality key" should "be refused by name" in {
    // DuckDB returns 29 rows: every a row against every b row with a.v < b.p.
    refused(
      "select a.k, a.v, b.p from a join b on a.v < b.p order by a.k, a.v, b.p",
      "JOIN is not supported",
      tables,
    )
  }

  "a join against an empty right side with a cross-column inequality" should "be refused by name" in {
    refused(
      "select a.k, a.v, b.p from a join emptyb on a.k = emptyb.k and a.v < emptyb.p order by a.k",
      "JOIN is not supported",
      tables,
    )
    refused(
      "select a.k, a.v, b.p from a left join emptyb on a.k = emptyb.k and a.v < emptyb.p order by a.k",
      "JOIN is not supported",
      tables,
    )
  }
