package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Aggregate `FILTER (WHERE ...)` clauses (assignment 1381). Scarlet refuses every FILTER form:
 * ungrouped it is misclassified as a window function ("a window function is not supported") and
 * grouped it hits the grouped-select shape refusal. Each refusal is pinned with the DuckDB answer,
 * so a Tier A fix can be queued against them. Plain aggregates without FILTER agree with DuckDB
 * through [[SqlQueryCheck.duckPaths]].
 *
 * DuckDB answers on this fixture:
 *   - `count(*) filter (where k > 2)` -> `Int64(4)`
 *   - `count(k) filter (where k > 2)` -> `Int64(4)`
 *   - `sum(x) filter (where k > 2)` -> `Float64(18.0)`
 *   - `avg(x) filter (where x > 0.0)` -> `Float64(5.125)`
 *   - `min(x) filter (where k > 2), max(x) filter (where k > 2)` -> `Float64(0.0), Float64(9.0)`
 *   - `count(distinct s) filter (where k > 2)` -> `Int64(4)`
 *   - `g, sum(x) filter (where k > 2) group by g` -> `(1, 9.0), (2, 9.0)`
 */
final class TestDifferentialAggregateFilter1381
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  "count with FILTER" should "be refused" in {
    refused(
      "select count(*) filter (where k > 2) from t",
      "a window function is not supported",
      tables,
    )
    refused(
      "select count(k) filter (where k > 2) from t",
      "a window function is not supported",
      tables,
    )
    refused(
      "select count(distinct s) filter (where k > 2) from t",
      "a window function is not supported",
      tables,
    )
  }

  "sum, avg, min and max with FILTER" should "be refused" in {
    refused(
      "select sum(x) filter (where k > 2) from t",
      "a window function is not supported",
      tables,
    )
    refused(
      "select avg(x) filter (where x > 0.0) from t",
      "a window function is not supported",
      tables,
    )
    refused(
      "select min(x) filter (where k > 2), max(x) filter (where k > 2) from t",
      "a window function is not supported",
      tables,
    )
  }

  "a grouped aggregate with FILTER" should "be refused" in {
    refused(
      "select g, sum(x) filter (where k > 2) from t group by g order by g",
      "grouped select lists",
      tables,
    )
  }

  "plain aggregates without FILTER" should "match DuckDB" in {
    val (counts, _) = duckPaths("select count(*), count(k), count(distinct s) from t", tables)
    val _ = counts
    val (sums, _) = duckPaths("select sum(i), sum(x), avg(x) from t", tables)
    val _ = sums
    val (extremes, _) = duckPaths("select min(x), max(x), min(i), max(i) from t", tables)
    val _ = extremes
    val (grouped, _) = duckPaths(
      "select g, count(*), sum(x) from t group by g order by g",
      tables,
    )
    val _ = grouped
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6)),
          WideInput.nullableInts(
            "i",
            Array(10, 20, 30, 40, 50, 60),
            Array(true, true, true, true, true, false),
          ),
          WideInput
            .nullableInts("g", Array(1, 1, 2, 2, 2, 1), Array(true, true, true, true, true, true)),
          WideInput.nullableDoubles(
            "x",
            Array(2.5, -1.0, 7.5, 1.5, 0.0, 9.0),
            Array(true, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "s",
            Array("apple", "x", "cherry", "banana", "apple", "date"),
            Array(true, true, true, true, true, true),
          ),
        ),
        1,
      ),
    )
