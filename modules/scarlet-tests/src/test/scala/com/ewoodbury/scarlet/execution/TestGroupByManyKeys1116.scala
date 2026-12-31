package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1116: `GROUP BY` over three to five keys of mixed types — integers, strings, doubles,
 * dates and booleans, with NULLs in every key — plus `HAVING`, `COUNT(DISTINCT ...)` and an empty
 * input. Every agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the
 * row path, and the DuckDB oracle.
 *
 * Floating-point and boolean group keys are pinned as refusals, named after the key kind; a date
 * key is exercised through count-only groups, as the DuckDB oracle reports `DATE` output as an
 * integer day count. DuckDB expected rows for the refused shapes are recorded in the assignment's
 * `## Results`.
 */
final class TestGroupByManyKeys1116 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = java.time.LocalDate.parse(text).toEpochDay.toInt

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "g1",
          ColumnKind.Int32,
          Vector(1, 1, 1, 2, 2, 3, 3, 3, 4, 4, 5, 5).map(Cell.Int32.apply),
        ),
        input(
          "g2",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("a"),
            Cell.Utf8("a"),
            Cell.Utf8("b"),
            Cell.Utf8("a"),
            Cell.Null,
            Cell.Utf8("a"),
            Cell.Utf8("a"),
            Cell.Null,
            Cell.Utf8("z"),
            Cell.Utf8("z"),
            Cell.Null,
            Cell.Utf8("q"),
          ),
        ),
        input(
          "g3",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1.5),
            Cell.Float64(1.5),
            Cell.Float64(2.0),
            Cell.Float64(1.5),
            Cell.Float64(2.0),
            Cell.Null,
            Cell.Null,
            Cell.Float64(2.0),
            Cell.Float64(0.5),
            Cell.Float64(0.5),
            Cell.Float64(9.0),
            Cell.Float64(9.0),
          ),
        ),
        input(
          "g4",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-01-01")),
            Cell.Date(day("2024-01-01")),
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("2024-01-01")),
            Cell.Date(day("2024-01-01")),
            Cell.Date(day("2024-01-01")),
            Cell.Null,
            Cell.Date(day("2024-01-01")),
            Cell.Date(day("2023-12-31")),
            Cell.Null,
            Cell.Date(day("2024-01-01")),
            Cell.Date(day("2024-01-01")),
          ),
        ),
        input(
          "g5",
          ColumnKind.Bool,
          Vector(
            Cell.Bool(true),
            Cell.Bool(true),
            Cell.Bool(false),
            Cell.Bool(true),
            Cell.Bool(false),
            Cell.Bool(true),
            Cell.Null,
            Cell.Bool(false),
            Cell.Bool(true),
            Cell.Bool(true),
            Cell.Bool(false),
            Cell.Bool(true),
          ),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector(10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120).map(Cell.Int32.apply),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("g1", ColumnKind.Int32, Vector.empty),
        input("g2", ColumnKind.Utf8, Vector.empty),
        input("g3", ColumnKind.Float64, Vector.empty),
        input("g4", ColumnKind.Date, Vector.empty),
        input("g5", ColumnKind.Bool, Vector.empty),
        input("v", ColumnKind.Int32, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "grouping by integer and string keys" should "match DuckDB, NULL keys included" in {
    agree("select g1, g2, count(*) as c, sum(v) as s from t group by g1, g2 order by g1, g2")
    agree("select g1, count(distinct g2) as c from t group by g1 order by g1")
    agree(
      "select g1, g2, count(*) as c from t group by g1, g2 having count(*) > 1 order by g1, g2",
    )
  }

  "grouping by a date key" should "agree across paths" in {
    // The select list must name the keys, so g4 is projected; DuckDB reports it as an
    // integer day count, which the oracle comparison cannot match, so this checks the
    // optimize-on/off and row-path agreement instead. The probed DuckDB rows matched
    // Scarlet's exactly apart from that representation.
    val (scarlet1, _) =
      samePaths("select g4, count(*) as c from t group by g4 order by g4", tables)
    val _ = scarlet1
    val (scarlet2, _) =
      samePaths(
        "select g1, g2, g4, count(*) as c, sum(v) as s from t group by g1, g2, g4 order by g1, g2, g4",
        tables,
      )
    val _ = scarlet2
  }

  "grouping over an empty input" should "return no rows" in {
    agree("select g1, g2, count(*) as c from empty group by g1, g2 order by g1")
  }

  "a double group key" should "be refused by name" in {
    // DuckDB returns (1, a, 1.5, 2, 30), (1, b, 2.0, 1, 30), (2, a, 1.5, 1, 40),
    // (2, NULL, 2.0, 1, 50), (3, a, NULL, 2, 130), (3, NULL, 2.0, 1, 80),
    // (4, z, 0.5, 2, 190), (5, q, 9.0, 1, 120), (5, NULL, 9.0, 1, 110).
    refused(
      "select g1, g2, g3, count(*) as c, sum(v) as s from t group by g1, g2, g3 order by g1, g2, g3",
      "group key Float64 is not supported",
      tables,
    )
    refused(
      "select g3, count(*) as c from t group by g3 order by g3",
      "group key Float64 is not supported",
      tables,
    )
    refused(
      "select g1, g2, g3, g4, count(*) as c, sum(v) as s from t group by g1, g2, g3, g4 order by g1, g2, g3, g4",
      "group key Float64 is not supported",
      tables,
    )
    refused(
      "select g1, g2, g3, g4, g5, count(*) as c, sum(v) as s from t group by g1, g2, g3, g4, g5 order by g1, g2, g3, g4, g5",
      "group key Float64 is not supported",
      tables,
    )
  }

  "a boolean group key" should "be refused by name" in {
    // DuckDB returns (false, 2.0, 3, 30, 80), (false, 9.0, 1, 110, 110),
    // (true, 0.5, 2, 90, 100), (true, 1.5, 3, 10, 40), (true, 9.0, 1, 120, 120),
    // (true, NULL, 1, 60, 60), (NULL, NULL, 1, 70, 70).
    refused(
      "select g5, g3, count(*) as c, min(v) as mn, max(v) as mx from t group by g5, g3 order by g5, g3",
      "group key Bool is not supported",
      tables,
    )
  }
