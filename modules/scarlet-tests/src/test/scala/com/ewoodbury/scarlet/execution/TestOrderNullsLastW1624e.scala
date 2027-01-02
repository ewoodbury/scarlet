package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment W1624e, from `order/issue_11936.test` record 3.
 *
 * The record orders `test(col1 INT, col2 INT2[][][][][][])` by `col1 NULLS LAST, col2` and the
 * sweep saw 0 as the first row instead of 1. Scarlet has no nested-list type, so `col2` here is a
 * plain int with the same shape: one null `col2`, two null `col1` rows. These checks pin the
 * ordering shape itself against DuckDB, on both paths.
 */
final class TestOrderNullsLastW1624e extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val col1 = Array(1000000000, 1000000001, 0, 0, 1)
  private val col1Present = Array(true, true, false, false, true)
  private val col2 = Array(0, 1, 1, 1, 1)
  private val col2Present = Array(false, true, true, true, true)

  private val test: Map[String, Dataset[Row]] =
    Map(
      "test" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("col1", col1, col1Present),
          WideInput.nullableInts("col2", col2, col2Present),
        ),
      ),
    )

  "order/issue_11936.test" should "put the smallest non-null col1 first with NULLS LAST" in {
    val _ = duckPaths(
      "select col1, col2 from test order by col1 nulls last, col2",
      test,
    )
  }

  it should "break null col1 ties on col2" in {
    val tied: Map[String, Dataset[Row]] =
      Map(
        "test" -> DatasetPlans.ofColumns(
          Vector(
            WideInput.nullableInts("col1", Array(0, 0, 2), Array(false, false, true)),
            WideInput.nullableInts("col2", Array(2, 1, 9), Array(true, true, true)),
          ),
        ),
      )
    val _ = duckPaths(
      "select col1, col2 from test order by col1 nulls last, col2",
      tied,
    )
  }
