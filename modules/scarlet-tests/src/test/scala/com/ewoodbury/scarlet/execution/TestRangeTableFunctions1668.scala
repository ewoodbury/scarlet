package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1668. `range` stops before the end and `generate_series` keeps it, including a series
 * longer than one generated batch and a series beside another table. A date or timestamp argument
 * stays a named refusal while intervals are not a series step.
 */
final class TestRangeTableFunctions1668 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val none: Map[String, Dataset[Row]] = Map.empty

  private val t: Map[String, Dataset[Row]] =
    Map("t" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1, 2)))))

  "range and generate_series" should "match DuckDB's integer bounds" in {
    val _ = duckPaths("select * from range(3)", none)
    val _ = duckPaths("select * from range(2, 5)", none)
    val _ = duckPaths("select * from range(5, 0, -1)", none)
    val _ = duckPaths("select * from range(0, 10, 3)", none)
    val _ = duckPaths("select * from range(0, 6, 2)", none)
    val _ = duckPaths("select * from range(0, 5, 10)", none)
    val _ = duckPaths("select * from range(5, 5)", none)
    val _ = duckPaths("select * from range(-3)", none)
    val _ = duckPaths("select range from range(3)", none)
    val _ = duckPaths("select * from generate_series(2, 5)", none)
    val _ = duckPaths("select * from generate_series(5, 0, -1)", none)
    val _ = duckPaths("select * from generate_series(5, 5)", none)
    val _ = duckPaths("select * from generate_series(0, 10, 3)", none)
    val _ = duckPaths("select * from generate_series(0, 6, 2)", none)
    val _ = duckPaths("select generate_series from generate_series(1, 3)", none)
  }

  it should "rename the column and join the series with a table" in {
    val _ = duckPaths("select i from range(3) r(i)", none)
    val _ = duckPaths("select i from range(1) t(i)", none)
    val _ = duckPaths("select i from range(10, 40, 10) r(i)", none)
    val _ = duckPaths("select i from generate_series(0, 4, 1) tbl(i)", none)
    val _ = duckPaths("select id, i from t, range(3) r(i) order by id, i", t)
    val _ = duckPaths("select id from t, range(3) r(i) where id = i order by id", t)
  }

  it should "match DuckDB across more than one generated batch" in {
    val _ = duckPaths("select * from range(1500)", none)
    val _ = duckPaths("select * from generate_series(0, 1499)", none)
  }

  it should "refuse a zero step, a date series, and any other table function by name" in {
    refused("select * from range(1, 5, 0)", "zero", none)
    refused("select * from generate_series(1, 5, 0)", "zero", none)
    refused(
      "select * from range(date '2021-02-04', date '2021-02-06', interval 1 day)",
      "date or timestamp",
      none,
    )
    refused(
      "select * from generate_series(timestamp '2021-02-04 19:30:00', " +
        "timestamp '2021-02-04 21:30:00', interval 1 hour)",
      "date or timestamp",
      none,
    )
    refused("select * from generate_series(3)", "generate_series", none)
    refused("select * from foo(1)", "table function", none)
  }
