package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Grouped string outputs built from a plain `Array[String]` (null slot = absent) instead of a
 * `Vector` of `Option[String]`: string keys with a null-key group, multi-key groups with a string
 * key, and string MIN/MAX with an all-null group, compared on the optimize on/off, columnar, row,
 * and DuckDB paths.
 */
final class TestGroupStringOutput_729 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val g: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "k",
            Array("b", "a", "", "b", "c", "a", "b"),
            Array(true, true, true, true, true, true, false),
          ),
          WideInput.nullableLongs(
            "v",
            Array(10L, 20L, 30L, 40L, 50L, 60L, 70L),
            Array(true, true, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "s",
            Array("pear", "apple", "fig", "banana", "", "apple", "kiwi"),
            Array(true, true, true, true, false, true, true),
          ),
        ),
        2,
      ),
    )

  private val empty: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings("k", Array.empty[String], Array.emptyBooleanArray),
          WideInput.nullableLongs("v", Array.emptyLongArray, Array.emptyBooleanArray),
          WideInput.nullableStrings("s", Array.empty[String], Array.emptyBooleanArray),
        ),
        2,
      ),
    )

  "grouped string keys" should "keep the null-key group and order" in {
    duckPaths("SELECT k, COUNT(*) AS n FROM g GROUP BY k ORDER BY 1", g)
  }

  it should "keep a string key in multi-key groups" in {
    duckPaths("SELECT k, v, COUNT(*) AS n FROM g GROUP BY k, v ORDER BY 1, 2", g)
  }

  "string MIN and MAX" should "keep nulls for an all-null group" in {
    duckPaths("SELECT k, MIN(s), MAX(s) FROM g GROUP BY k ORDER BY 1", g)
  }

  "empty input" should "produce no groups" in {
    duckPaths("SELECT k, COUNT(*) AS n FROM g GROUP BY k ORDER BY 1", empty)
    duckPaths("SELECT k, MIN(s), MAX(s) FROM g GROUP BY k ORDER BY 1", empty)
  }
