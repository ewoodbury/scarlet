package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1125: `REPLACE` and regular-expression functions — `regexp_matches` (two arguments),
 * `regexp_replace`, `regexp_extract`, `regexp_like` and `regexp_matches` with a flags argument —
 * over strings with NULLs, plus the functions in `GROUP BY`, `ORDER BY` and `WHERE`. Every
 * agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and
 * the DuckDB oracle.
 *
 * `regexp_replace` and `regexp_extract` are pinned as named refusals, as are the three-argument
 * `regexp_matches` and `regexp_like` (DuckDB has no such function either). DuckDB expected rows
 * for the refused shapes are recorded in the assignment's `## Results`.
 */
final class TestReplaceRegexp1125 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "s",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("banana"),
            Cell.Utf8("hello world"),
            Cell.Utf8("aaa"),
            Cell.Utf8(""),
            Cell.Null,
            Cell.Utf8("abc123def456"),
            Cell.Utf8("UPPER lower"),
            Cell.Utf8("a1b2c3"),
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("s", ColumnKind.Utf8, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "`replace`" should "match DuckDB, including empty needles and NULLs" in {
    agree("select k, replace(s, 'a', 'X') as r from t order by k")
    agree("select k, replace(s, 'l', 'L') as r from t order by k")
    agree("select k, replace(s, '', 'X') as r from t order by k")
    agree("select k, replace(s, 'a', '') as r from t order by k")
    agree("select k, replace('', 'a', 'X') as r from t order by k")
    agree("select k, replace(s, 'A', 'X') as r from t order by k")
  }

  "`replace` in GROUP BY and ORDER BY" should "match DuckDB" in {
    agree(
      "select replace(s, 'a', 'X') as r, count(*) as c from t group by replace(s, 'a', 'X') order by r",
    )
    agree("select k, replace(s, 'a', 'X') as r from t order by replace(s, 'a', 'X')")
  }

  "`regexp_matches` with two arguments" should "match DuckDB" in {
    agree("select k, regexp_matches(s, '^a') as r from t order by k")
    agree("select k, regexp_matches(s, 'a+') as r from t order by k")
    agree("select k, regexp_matches(s, '[0-9]') as r from t order by k")
    agree("select k, regexp_matches(s, '^hello') as r from t order by k")
  }

  "`regexp_matches` with a flags argument" should "be refused by name" in {
    // DuckDB returns false, true, false, false, NULL, false, false, false.
    refused(
      "select k, regexp_matches(s, 'HELLO', 'i') as r from t order by k",
      "that function is not supported",
      tables,
    )
  }

  "`regexp_like`" should "be refused by name, as DuckDB has no such function" in {
    refused(
      "select k, regexp_like(s, 'a+') as r from t order by k",
      "that function is not supported",
      tables,
    )
  }

  "`regexp_replace`" should "be refused by name" in {
    // DuckDB returns (1, banana), (2, hello world), (3, aaa), (4, ''), (5, NULL),
    // (6, abc#def456), (7, UPPER lower), (8, a#b2c3).
    refused(
      "select k, regexp_replace(s, '[0-9]+', '#') as r from t order by k",
      "regexp_replace is not supported",
      tables,
    )
    refused(
      "select k, regexp_replace(s, 'a', 'X') as r from t order by k",
      "regexp_replace is not supported",
      tables,
    )
    refused(
      "select k, regexp_replace(s, 'a', 'X', 'g') as r from t order by k",
      "regexp_replace is not supported",
      tables,
    )
    refused(
      "select k, regexp_replace(s, '([a-z]+)', '[$1]') as r from t order by k",
      "regexp_replace is not supported",
      tables,
    )
  }

  "`regexp_extract`" should "be refused by name" in {
    // DuckDB returns (1, ''), (2, ''), (3, ''), (4, ''), (5, NULL), (6, 123), (7, ''), (8, 1).
    refused(
      "select k, regexp_extract(s, '([0-9]+)') as r from t order by k",
      "regexp_extract is not supported",
      tables,
    )
    refused(
      "select k, regexp_extract(s, '([a-z]+)([0-9]+)', 2) as r from t order by k",
      "regexp_extract is not supported",
      tables,
    )
    refused(
      "select k, regexp_extract(s, 'z') as r from t order by k",
      "regexp_extract is not supported",
      tables,
    )
  }

  "a `replace` comparison in WHERE" should "still error, pending DuckDB parity" in {
    // DuckDB returns (3, XXX), (6, Xbc123def456), (8, X1b2c3). Scarlet refuses the shape
    // with `a string is not supported`.
    refused(
      "select k, replace(s, 'a', 'X') as r from t where replace(s, 'a', 'X') like 'X%' order by k",
      "a string is not supported",
      tables,
    )
  }

  "`regexp_matches` as a WHERE condition" should "be refused by name" in {
    // DuckDB returns (1, true), (3, true), (6, true), (8, true).
    refused(
      "select k, regexp_matches(s, 'a') as r from t where regexp_matches(s, 'a') order by k",
      "that function is not supported",
      tables,
    )
  }
