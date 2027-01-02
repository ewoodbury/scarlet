package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1675: `list_position` / `list_indexof`, `list_has_any`, `list_has_all`, and
 * `list_intersect` over list literals, on the columnar and row paths and against DuckDB.
 * `list_contains` NULL handling is unchanged and pinned in `TestSqlListCore1672`.
 */
final class TestSqlListSearch1675 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("i", Array(1, 2, 3)),
          WideInput.strings("s", Array("a", "b", "c")),
        ),
        1,
      ),
    )

  private def agree(sql: String): Unit =
    val _ = duckPaths(sql, tables)

  private val positions = Vector(
    "select list_position([1, 2, 1], 1) from t where i = 1",
    "select list_position([1, 2], 3) from t where i = 1",
    "select list_position(NULL::INT[], 1) from t where i = 1",
    "select list_position([1, NULL, 2], NULL) from t where i = 1",
    "select list_position([1, 2], NULL) from t where i = 1",
    "select list_position([], 1) from t where i = 1",
    "select list_position([1, 2], 2.0) from t where i = 1",
    "select list_position([1.0, 2.0], 2) from t where i = 1",
    "select list_position([NULL, 1], 1) from t where i = 1",
    "select list_position([1, 2], 1.5) from t where i = 1",
    "select list_position(['a', 'b'], 'a') from t where i = 1",
    "select list_position([date '2024-01-01'], date '2024-01-02') from t where i = 1",
    "select list_position([date '2024-01-01'], date '2024-01-01') from t where i = 1",
    "select list_indexof([1, 2, 1], 1) from t where i = 1",
    "select list_indexof([1, 2], 3) from t where i = 1",
    "select list_position([i, i + 1], i + 1) from t order by i",
    "select list_position([i, i + 1], i) from t order by i",
    "select list_position([NULL, i], NULL) from t order by i",
  )

  private val hasAny = Vector(
    "select list_has_any([1, 2], [2, 3]) from t where i = 1",
    "select list_has_any([1, 2], [3, 4]) from t where i = 1",
    "select list_has_any(NULL::INT[], [1]) from t where i = 1",
    "select list_has_any([1, 2], NULL::INT[]) from t where i = 1",
    "select list_has_any([1, NULL], [NULL]) from t where i = 1",
    "select list_has_any([1, 2], [NULL]) from t where i = 1",
    "select list_has_any([], [1]) from t where i = 1",
    "select list_has_any([], []) from t where i = 1",
    "select list_has_any([NULL], [NULL]) from t where i = 1",
    "select list_has_any([1], [1, NULL]) from t where i = 1",
    "select list_has_any([1, 2], [NULL, 2]) from t where i = 1",
    "select list_has_any([i, i + 1], [i + 1, 99]) from t order by i",
    "select list_has_any([i], [99]) from t order by i",
    "select i from t where list_has_any([i, i + 1], [2]) order by i",
  )

  private val hasAll = Vector(
    "select list_has_all([1, 2, 3], [1, 3]) from t where i = 1",
    "select list_has_all([1, 2], [1, 3]) from t where i = 1",
    "select list_has_all([1, 2], []) from t where i = 1",
    "select list_has_all(NULL::INT[], [1]) from t where i = 1",
    "select list_has_all([1, 2], NULL::INT[]) from t where i = 1",
    "select list_has_all([1, NULL], [NULL]) from t where i = 1",
    "select list_has_all([1, 2], [NULL]) from t where i = 1",
    "select list_has_all([1, 1], [1, 1]) from t where i = 1",
    "select list_has_all([1, 2], [2, 2]) from t where i = 1",
    "select list_has_all([1, 2], [2, NULL]) from t where i = 1",
    "select list_has_all([NULL], [1]) from t where i = 1",
    "select list_has_all([i, i + 1], [i]) from t order by i",
    "select list_has_all([i], [i + 1]) from t order by i",
    "select i from t where list_has_all([i, i + 1], [1, 2]) order by i",
  )

  private val intersects = Vector(
    "select list_intersect([1, 2, 2, 3], [2, 2, 4]) from t where i = 1",
    "select list_intersect([1, 2], [3, 4]) from t where i = 1",
    "select list_intersect(NULL::INT[], [1]) from t where i = 1",
    "select list_intersect([1, 2], NULL::INT[]) from t where i = 1",
    "select list_intersect([1, NULL, 2], [NULL, 2]) from t where i = 1",
    "select list_intersect([1, 2], [NULL]) from t where i = 1",
    "select list_intersect([], [1]) from t where i = 1",
    "select list_intersect([2, 1, 2], [2]) from t where i = 1",
    "select list_intersect(['a', 'b', 'a'], ['a', 'c']) from t where i = 1",
    "select list_intersect([3, 1, 2], [2, 3]) from t where i = 1",
    "select list_intersect([1, 2, 1], [1]) from t where i = 1",
    "select list_intersect([1, 2], [2, NULL]) from t where i = 1",
    "select list_intersect([1, NULL], [1, NULL]) from t where i = 1",
    "select list_intersect([i, i + 1, i], [i + 1]) from t order by i",
    "select list_intersect([i, i + 1], [99]) from t order by i",
  )

  "list_position and list_indexof" should "agree with DuckDB on both paths" in {
    positions.foreach(agree)
  }

  "list_has_any" should "agree with DuckDB on both paths" in {
    hasAny.foreach(agree)
  }

  "list_has_all" should "agree with DuckDB on both paths" in {
    hasAll.foreach(agree)
  }

  "list_intersect" should "agree with DuckDB on both paths" in {
    intersects.foreach(agree)
  }

  it should "refuse mismatched kinds, non-lists, and nested elements by name" in {
    refused(
      "select list_position([1, 2], 'x') from t where i = 1",
      "list_position of List(Int32) and Utf8 is not supported",
      tables,
    )
    refused(
      "select list_position(i, 1) from t where i = 1",
      "list_position of Int32 is not supported",
      tables,
    )
    refused(
      "select list_has_any([1, 2], ['x']) from t where i = 1",
      "list_has_any of List(Int32) and List(Utf8) is not supported",
      tables,
    )
    refused(
      "select list_has_all([1, 2], 'x') from t where i = 1",
      "list_has_all of List(Int32) and Utf8 is not supported",
      tables,
    )
    refused(
      "select list_position([[1], [2]], [2]) from t where i = 1",
      "list_position of List(List(Int32))",
      tables,
    )
    refused(
      "select list_intersect([[1], [2]], [[2]]) from t where i = 1",
      "list_intersect of List(List(Int32))",
      tables,
    )
  }
