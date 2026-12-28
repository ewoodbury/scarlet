package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Row}

/**
 * Grouped `COUNT(DISTINCT)` through the attach path: null distinct values and null keys, empty
 * strings, longs above 2^31, two-key groups, and decimal values written at different scales that
 * are numerically equal.
 */
final class TestGroupedDistinctAttach_737 extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private val g: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts(
            "k",
            Array(1, 1, 1, 2, 2, 2, 0, 0, 0, 0),
            Array(true, true, true, true, true, true, true, true, true, false),
          ),
          WideInput.nullableInts(
            "v",
            Array(5, 5, -3, 5, 0, 0, 7, 7, 0, 9),
            Array(true, true, true, true, true, false, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "s",
            Array("a", "b", "a", "", "", "c", "a", "", "x", "z"),
            Array(true, true, true, true, true, true, true, true, true, true),
          ),
          WideInput.longs(
            "big",
            Array(3000000000L, 3000000000L, -3000000000L, 1L, 1L, 2L, 7L, 7L, 8L, 9L),
          ),
        ),
        3,
      ),
    )

  "grouped distinct" should "agree with DuckDB on int values with nulls and negative values" in {
    duckPaths(
      "SELECT k, COUNT(DISTINCT v) AS d FROM g WHERE k IS NOT NULL GROUP BY k ORDER BY k",
      g,
    )
  }

  it should "keep a null key as its own group" in {
    duckPaths(
      "SELECT k, COUNT(DISTINCT v) AS d FROM g GROUP BY k ORDER BY k",
      g,
    )
  }

  it should "count an empty string and repeat values across partitions" in {
    duckPaths(
      "SELECT k, COUNT(DISTINCT s) AS d FROM g WHERE k IS NOT NULL GROUP BY k ORDER BY k",
      g,
    )
  }

  it should "count longs above 2^31 and negative longs" in {
    duckPaths(
      "SELECT k, COUNT(DISTINCT big) AS d FROM g WHERE k IS NOT NULL GROUP BY k ORDER BY k",
      g,
    )
  }

  it should "count distinct values for two-key groups" in {
    duckPaths(
      "SELECT k, s, COUNT(DISTINCT v) AS d FROM g WHERE k IS NOT NULL GROUP BY k, s ORDER BY k, s",
      g,
    )
  }

  it should "count decimal values equal at different scales as one" in {
    val fields = Vector(
      ColumnField("k", ColumnKind.Int32),
      ColumnField("d", ColumnKind.Decimal(10, 2)),
    )
    val scale1 = BatchColumns.batch(
      Vector(
        Int32Column.of(Array(1, 1, 1), Validity.allValid(3), 3),
        DecimalColumn.of(10, 1, Array(10L, 20L, 10L), Validity.allValid(3), 3),
      ),
    )
    val scale2 = BatchColumns.batch(
      Vector(
        Int32Column.of(Array(1, 1, 1, 2), Validity.allValid(4), 4),
        DecimalColumn.of(10, 2, Array(100L, 200L, 150L, 50L), Validity.allValid(4), 4),
      ),
    )
    val grouped = BatchColumns.batch(Vector(Int32Column.of(Array(1, 2), Validity.allValid(2), 2)))
    val result = WideDistinct.attach(grouped, Vector(scale1, scale2), fields, 0, None, 1)
    result.columns.lastOption match
      case Some(column: Int64Column) =>
        // group 1: 1.0, 2.0, 1.5; group 2: 0.5
        column.values.toVector shouldBe Vector(3L, 1L)
      case other => fail(s"distinct count column $other")
  }
