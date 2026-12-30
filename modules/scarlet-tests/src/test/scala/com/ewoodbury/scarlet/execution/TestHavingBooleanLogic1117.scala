package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1117: `HAVING` combining several aggregates through `AND`, `OR` and `NOT`,
 * comparisons between two aggregates, aggregates of expressions, and `NULL` aggregate results.
 * Single-aggregate `HAVING` and `IS NULL` forms were covered in 709/725; this suite takes the
 * boolean combinations. Every query runs through [[SqlQueryCheck.agreePaths]] except shapes
 * Scarlet refuses by name, pinned with [[SqlQueryCheck.refused]].
 *
 * Fixture groups: `k = 1` has `v = 10, 20`; `k = 2` has `v = 5, NULL`; `k = 3` has only `NULL`s;
 * `k = 4` has `v = 100`; the `NULL` key has `v = 7, 8`.
 */
final class TestHavingBooleanLogic1117 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts(
        "k",
        Array(1, 1, 2, 2, 3, 3, 4, 0, 0),
        Array(true, true, true, true, true, true, true, false, false),
      ),
      WideInput.nullableInts(
        "v",
        Array(10, 20, 5, 0, 0, 0, 100, 7, 8),
        Array(true, true, true, false, false, false, true, true, true),
      ),
    ),
    3,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t)

  private def group(key: Option[Int], count: Int): Vector[Cell] =
    Vector(if key.isEmpty then Cell.Null else Cell.Int32(key.get), Cell.Int64(count.toLong))

  "having with AND" should "keep groups passing both sides" in {
    agreePaths(
      "select k, count(*) from t group by k having count(*) >= 2 and sum(v) > 10 order by k asc nulls last",
      List(group(Some(1), 2), group(None, 2)),
      tables,
    )
  }

  "having with OR" should "keep groups passing either side" in {
    agreePaths(
      "select k, count(*) from t group by k having count(*) >= 2 or sum(v) > 50 order by k asc nulls last",
      List(
        group(Some(1), 2),
        group(Some(2), 2),
        group(Some(3), 2),
        group(Some(4), 1),
        group(None, 2),
      ),
      tables,
    )
  }

  "having with NOT" should "keep groups failing the inner test" in {
    agreePaths(
      "select k, count(*) from t group by k having not (count(*) >= 2) order by k asc nulls last",
      List(group(Some(4), 1)),
      tables,
    )
  }

  "having with NOT over AND" should "drop the unknown all-null group" in {
    agreePaths(
      "select k, count(*) from t group by k having not (count(*) >= 2 and sum(v) > 10) order by k asc nulls last",
      List(group(Some(2), 2), group(Some(4), 1)),
      tables,
    )
  }

  "having comparing max with min" should "stay refused by name in SqlGroup: DuckDB returns (1, 2), (null, 2)" in {
    refused(
      "select k, count(*) from t group by k having max(v) > min(v) order by k asc nulls last",
      "that function is not supported",
      tables,
    )
  }

  "having comparing sum with avg" should "stay refused by name in SqlGroup: DuckDB returns (1, 2), (null, 2)" in {
    refused(
      "select k, count(*) from t group by k having sum(v) > avg(v) order by k asc nulls last",
      "that function is not supported",
      tables,
    )
  }

  "having comparing sum with min and max" should "stay refused by name in SqlGroup: DuckDB returns every non-null group" in {
    refused(
      "select k, count(*) from t group by k having sum(v) >= min(v) and sum(v) <= max(v) * 2 order by k asc nulls last",
      "that function is not supported",
      tables,
    )
  }

  "having over an expression aggregate" should "stay refused by name in SqlGroup: DuckDB returns (1, 2), (4, 1)" in {
    refused(
      "select k, count(*) from t group by k having sum(v + 1) > 20 order by k asc nulls last",
      "that function is not supported",
      tables,
    )
  }

  "having over an expression of aggregates" should "stay refused by name in SqlGroup: DuckDB returns (1, 2)" in {
    refused(
      "select k, count(*) from t group by k having count(*) >= 2 and max(v) - min(v) > 5 order by k asc nulls last",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "having counting non-null values" should "keep only the all-null group" in {
    agreePaths(
      "select k, count(*) from t group by k having count(v) = 0 order by k asc nulls last",
      List(group(Some(3), 2)),
      tables,
    )
  }

  "having with OR over a null aggregate" should "keep the null-sum group only when count is 0" in {
    agreePaths(
      "select k, count(*) from t group by k having sum(v) > 10 or count(v) = 0 order by k asc nulls last",
      List(group(Some(1), 2), group(Some(3), 2), group(Some(4), 1), group(None, 2)),
      tables,
    )
  }

  "having with IS NOT NULL and AND" should "drop the all-null group" in {
    agreePaths(
      "select k, count(*) from t group by k having count(*) >= 2 and sum(v) is not null order by k asc nulls last",
      List(group(Some(1), 2), group(Some(2), 2), group(None, 2)),
      tables,
    )
  }

  "having that filters every group" should "keep no rows" in {
    agreePaths(
      "select k, count(*) from t group by k having count(*) > 100 order by k asc nulls last",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "having with BETWEEN over an aggregate" should "stay refused by name in SqlGroup" in {
    // DuckDB returns (1, 2), (4, 1), (null, 2). SqlGroup compare does not take a Between.
    refused(
      "select k, count(*) from t group by k having sum(v) between 10 and 200 order by k asc nulls last",
      "BETWEEN is not supported",
      tables,
    )
  }
