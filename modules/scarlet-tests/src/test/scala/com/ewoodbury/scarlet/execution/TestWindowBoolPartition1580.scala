package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.{Cell, ColumnKind, Row}

import DifferentialFixtures.input

/**
 * 1580: window functions partitioned by a Bool key. `WideWindow.compareAt` had no `BoolColumn`
 * case, so any such window crashed with `window key N is Bool`. The Bool order is false before
 * true, and a null key forms its own partition, as DuckDB does. Each query runs through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle.
 */
final class TestWindowBoolPartition1580 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "id",
            ColumnKind.Int32,
            Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply),
          ),
          input(
            "flag",
            ColumnKind.Bool,
            Vector(
              Cell.Bool(true),
              Cell.Bool(false),
              Cell.Null,
              Cell.Bool(true),
              Cell.Bool(false),
              Cell.Null,
              Cell.Bool(true),
              Cell.Bool(false),
            ),
          ),
          input(
            "v",
            ColumnKind.Int32,
            Vector(10, 20, 30, 40, 50, 60, 70, 80).map(Cell.Int32.apply),
          ),
        ),
        2,
      ),
    )

  "row_number partitioned by a Bool key" should "restart in each partition, nulls included" in {
    duckPaths(
      "select id, row_number() over (partition by flag order by id) as r from t order by id",
      tables,
    )
  }

  "first_value partitioned by a Bool key" should "read the first row of each partition" in {
    duckPaths(
      "select id, first_value(v) over (partition by flag order by id) as f from t order by id",
      tables,
    )
  }

  "nth_value partitioned by a Bool key" should "read the nth row of each partition" in {
    duckPaths(
      "select id, nth_value(v, 2) over (partition by flag order by id) as n from t order by id",
      tables,
    )
    duckPaths(
      "select id, nth_value(v, 1) over (partition by flag order by id) as n from t order by id",
      tables,
    )
  }
