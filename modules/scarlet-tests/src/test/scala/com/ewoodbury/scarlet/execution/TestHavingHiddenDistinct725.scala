package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/** HAVING on a hidden aggregate, IS NULL in HAVING, and several ungrouped distinct counts. */
final class TestHavingHiddenDistinct725 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def column(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val g: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          column(
            "k",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(3),
            ),
          ),
          column(
            "i",
            ColumnKind.Int32,
            Vector(Cell.Int32(10), Cell.Null, Cell.Int32(20), Cell.Int32(30), Cell.Null, Cell.Null),
          ),
          column(
            "s",
            ColumnKind.Utf8,
            Vector(Cell.Utf8("b"), Cell.Utf8("a"), Cell.Null, Cell.Utf8("c"), Cell.Null, Cell.Null),
          ),
        ),
        2,
      ),
    )

  "HAVING SUM IS NULL" should "keep the all-null group" in {
    val _ = duckPaths(
      "SELECT k, SUM(i) AS si FROM g GROUP BY k HAVING SUM(i) IS NULL ORDER BY k",
      g,
    )
  }

  "HAVING SUM IS NOT NULL" should "drop the all-null group" in {
    val _ = duckPaths(
      "SELECT k, SUM(i) AS si FROM g GROUP BY k HAVING SUM(i) IS NOT NULL ORDER BY k",
      g,
    )
  }

  "HAVING IS NULL AND a key compare" should "agree with DuckDB" in {
    val _ = duckPaths(
      "SELECT k, SUM(i) AS si FROM g GROUP BY k HAVING SUM(i) IS NULL AND k = 3 ORDER BY k",
      g,
    )
  }

  "HAVING NOT SUM IS NULL" should "agree with DuckDB" in {
    val _ = duckPaths(
      "SELECT k FROM g GROUP BY k HAVING NOT SUM(i) IS NULL ORDER BY k",
      g,
    )
  }

  "HAVING OR IS NULL" should "agree with DuckDB" in {
    val _ = duckPaths(
      "SELECT k, SUM(i) AS si FROM g GROUP BY k HAVING SUM(i) IS NULL OR SUM(i) > 40 ORDER BY k",
      g,
    )
  }

  "HAVING on an aggregate not in the select list" should "drop the hidden column" in {
    val _ = duckPaths("SELECT k FROM g GROUP BY k HAVING SUM(i) > 15 ORDER BY k", g)
    val _ = duckPaths(
      "SELECT k FROM g GROUP BY k HAVING SUM(i) IS NOT NULL ORDER BY SUM(i)",
      g,
    )
    val _ = duckPaths(
      "SELECT k, MIN(i) AS mi FROM g GROUP BY k HAVING SUM(i) > 15 ORDER BY k",
      g,
    )
  }

  "several COUNT DISTINCT without a group" should "agree with DuckDB" in {
    val _ = duckPaths("SELECT COUNT(DISTINCT i) AS di, COUNT(DISTINCT s) AS ds FROM g", g)
  }

  "a grouped query that already worked" should "agree with DuckDB" in {
    val _ = duckPaths(
      "SELECT k, COUNT(*) AS c FROM g GROUP BY k HAVING COUNT(*) > 1 ORDER BY k",
      g,
    )
  }

  "several grouped COUNT DISTINCT" should "agree with DuckDB" in {
    agreePaths(
      "SELECT k, COUNT(DISTINCT i) AS di, COUNT(DISTINCT s) AS ds FROM g GROUP BY k ORDER BY k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(0L), Cell.Int64(0L)),
      ),
      g,
    )
  }
