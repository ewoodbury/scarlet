package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1121: `ORDER BY` on plain columns, arithmetic expressions, aliases, ordinals and
 * unselected columns, with `NULLS LAST` in both directions, limits and offsets, and an empty
 * input. Every agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the
 * row path, and the DuckDB oracle.
 *
 * `NULLS FIRST` and function expressions in `ORDER BY` are pinned as refusals, as are ordinals out
 * of range and unknown columns (DuckDB errors on those too). DuckDB expected rows for the refused
 * shapes are recorded in the assignment's `## Results`.
 */
final class TestOrderByExpressionsAliases1121 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "g",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("b"),
            Cell.Utf8("a"),
            Cell.Utf8("a"),
            Cell.Null,
            Cell.Utf8("c"),
            Cell.Utf8("a"),
            Cell.Utf8("b"),
            Cell.Null,
          ),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(30),
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Null,
            Cell.Int32(20),
            Cell.Int32(10),
            Cell.Null,
            Cell.Int32(30),
          ),
        ),
        input(
          "f",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1.5),
            Cell.Float64(2.5),
            Cell.Float64(0.5),
            Cell.Null,
            Cell.Float64(1.5),
            Cell.Float64(2.5),
            Cell.Float64(0.5),
            Cell.Null,
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("g", ColumnKind.Utf8, Vector.empty),
        input("v", ColumnKind.Int32, Vector.empty),
        input("f", ColumnKind.Float64, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "ordering by a plain column" should "match DuckDB in both directions" in {
    agree("select k, g, v from t order by v")
    agree("select k, g, v from t order by v desc")
    agree("select k, g, v from t order by g, v")
    agree("select k, g, v from t order by g desc, v asc, k")
    agree("select k, g, v from t order by f desc nulls last, k")
    agree("select k, g, v from t order by v asc nulls last")
    agree("select k, g, v from t order by v desc nulls last")
  }

  "ordering by an unselected column" should "match DuckDB" in {
    agree("select k from t order by v")
    agree("select k, g, v from t order by f")
  }

  "ordering by ordinals and aliases" should "match DuckDB" in {
    agree("select k, g, v from t order by 2, 1")
    agree("select k, g, v from t order by 3 desc, 1")
    agree("select k, g, v as vv from t order by vv")
    agree("select k, g, v as vv from t order by vv desc, k")
    agree("select k, g, v as vv from t order by vv, 1")
  }

  "ordering by an arithmetic expression" should "match DuckDB" in {
    agree("select k, g, v from t order by v + 1")
    agree("select k, g, v from t order by v + k")
  }

  "ordering with a limit and offset" should "match DuckDB" in {
    agree("select k, g, v from t order by g, v limit 4")
    agree("select k, g, v from t order by v, k limit 3")
    agree("select k, g, v from t order by v desc, k limit 3 offset 2")
  }

  "a limit over tied order keys" should "still pick a row, pending DuckDB parity" in {
    // DuckDB returns (2, a, 10), (6, a, 10), (5, c, 20) for `order by v limit 3` and
    // (3, a, 20), (5, c, 20), (6, a, 10) for `order by v desc limit 3 offset 2`; Scarlet
    // picks the earlier input row (k = 3) for the tied 20s. Both are valid orderings; the
    // specs pin Scarlet's current choice.
    val (first, _) = samePaths("select k, g, v from t order by v limit 3", tables)
    first shouldBe List(
      Vector(Cell.Int32(2), Cell.Utf8("a"), Cell.Int32(10)),
      Vector(Cell.Int32(6), Cell.Utf8("a"), Cell.Int32(10)),
      Vector(Cell.Int32(3), Cell.Utf8("a"), Cell.Int32(20)),
    )
    val (second, _) = samePaths("select k, g, v from t order by v desc limit 3 offset 2", tables)
    second shouldBe List(
      Vector(Cell.Int32(3), Cell.Utf8("a"), Cell.Int32(20)),
      Vector(Cell.Int32(5), Cell.Utf8("c"), Cell.Int32(20)),
      Vector(Cell.Int32(2), Cell.Utf8("a"), Cell.Int32(10)),
    )
  }

  "ordering over an empty input" should "return no rows" in {
    agree("select k, g, v from empty order by v")
  }

  "`NULLS FIRST` in ORDER BY" should "be refused by name" in {
    // DuckDB returns (4, NULL, NULL), (7, b, NULL), (2, a, 10), ... for `asc nulls first`
    // and puts the NULLs first for `desc nulls first` as well.
    refused(
      "select k, g, v from t order by v asc nulls first",
      "ORDER BY is not supported",
      tables,
    )
    refused(
      "select k, g, v from t order by v desc nulls first",
      "ORDER BY is not supported",
      tables,
    )
  }

  "function expressions in ORDER BY" should "be refused by name" in {
    // DuckDB returns (1, b, 30), (2, a, 10), (3, a, 20), (5, c, 20), (6, a, 10), (7, b, NULL),
    // (4, NULL, NULL), (8, NULL, 30) for `length(g)`, and (4, NULL, NULL), (7, b, NULL),
    // (2, a, 10), ... for `coalesce(v, 0)`.
    refused("select k, g, v from t order by length(g)", "ORDER BY is not supported", tables)
    refused("select k, g, v from t order by upper(g)", "ORDER BY is not supported", tables)
    refused("select k, g, v from t order by coalesce(v, 0)", "ORDER BY is not supported", tables)
  }

  "ordinals out of range and unknown columns" should "be refused by name, as DuckDB errors" in {
    refused("select k, g, v from t order by 0", "ORDER BY is not supported", tables)
    refused("select k, g, v from t order by 4", "ORDER BY is not supported", tables)
    refused("select k, g, v from t order by nope", "ORDER BY is not supported", tables)
  }
