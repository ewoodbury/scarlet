package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1677: list sort and distinct functions over list literals, on the columnar and
 * row paths and against DuckDB. `list_distinct` drops nulls and keeps reverse first occurrences;
 * `list_grade_up` ranks ascending, stably, and only cases DuckDB agrees on are tested.
 */
final class TestSqlListSort1677 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  private val sorts = Vector(
    "select list_sort([3, 1, NULL, 2]) from t where i = 1",
    "select list_sort([3, 1, NULL, 2], 'DESC') from t where i = 1",
    "select list_sort([3, 1, NULL, 2], 'DESC', 'NULLS FIRST') from t where i = 1",
    "select list_sort([3, 1, NULL, 2], 'DESC', 'NULLS LAST') from t where i = 1",
    "select list_sort([3, 1, NULL, 2], 'ASC', 'NULLS FIRST') from t where i = 1",
    "select list_sort([3, 1, NULL, 2], 'asc', 'nulls first') from t where i = 1",
    "select list_sort(NULL::INT[]) from t where i = 1",
    "select list_sort([]) from t where i = 1",
    "select list_sort(['b', 'a', NULL]) from t where i = 1",
    "select list_sort([1.5, 1, 2.25]) from t where i = 1",
    "select list_sort([date '2024-01-03', date '2024-01-01']) from t where i = 1",
    "select list_sort([true, false, NULL]) from t where i = 1",
    "select list_sort([2, 1, 2]) from t where i = 1",
    "select list_sort([i, i + 2, i + 1]) from t order by i",
    "select list_sort([i + 1, i], 'DESC') from t order by i",
    "select list_reverse_sort([1, 3, NULL, 2]) from t where i = 1",
    "select list_reverse_sort([1, 3, NULL, 2], 'NULLS FIRST') from t where i = 1",
    "select list_reverse_sort([1, 3, NULL, 2], 'NULLS LAST') from t where i = 1",
    "select list_reverse_sort(NULL::INT[]) from t where i = 1",
    "select list_reverse_sort([i, i + 1]) from t order by i",
  )

  private val distincts = Vector(
    "select list_distinct([1, 1, NULL, NULL]) from t where i = 1",
    "select list_distinct([3, 1, 3, 2]) from t where i = 1",
    "select list_distinct([1, 2, 1, 3]) from t where i = 1",
    "select list_distinct(NULL::INT[]) from t where i = 1",
    "select list_distinct([]) from t where i = 1",
    "select list_distinct(['a', 'a', 'b']) from t where i = 1",
    "select list_distinct([1.5, 1.5, 2.0]) from t where i = 1",
    "select list_distinct([i, i + 1, i]) from t order by i",
    "select list_unique([1, 1, NULL]) from t where i = 1",
    "select list_unique([1, 2, 3]) from t where i = 1",
    "select list_unique(NULL::INT[]) from t where i = 1",
    "select list_unique([]) from t where i = 1",
    "select list_unique([NULL, NULL]) from t where i = 1",
    "select list_unique([i, i + 1, i]) from t order by i",
  )

  private val grades = Vector(
    "select list_grade_up([1, 2, 2, 3]) from t where i = 1",
    "select list_grade_up([3, 2, 1]) from t where i = 1",
    "select list_grade_up([1, 1]) from t where i = 1",
    "select list_grade_up([2, 2]) from t where i = 1",
    "select list_grade_up(['b', 'a', 'b']) from t where i = 1",
    "select list_grade_up([1.5, 1.0, 2.0]) from t where i = 1",
    "select list_grade_up([1, NULL, 2]) from t where i = 1",
    "select list_grade_up([NULL, 1]) from t where i = 1",
    "select list_grade_up(NULL::INT[]) from t where i = 1",
    "select list_grade_up([]) from t where i = 1",
  )

  "list_sort and list_reverse_sort" should "agree with DuckDB on both paths" in {
    sorts.foreach(agree)
  }

  "list_distinct and list_unique" should "agree with DuckDB on both paths" in {
    distincts.foreach(agree)
  }

  "list_grade_up" should "agree with DuckDB on both paths" in {
    grades.foreach(agree)
  }

  it should "refuse nested elements, bad words, and non-lists by name" in {
    refused(
      "select list_sort([[2], [1]]) from t where i = 1",
      "list_sort of List(List(Int32)) is not supported",
      tables,
    )
    refused(
      "select list_sort([3, 1, NULL, 2], 'NULLS FIRST') from t where i = 1",
      "list_sort with NULLS FIRST is not supported",
      tables,
    )
    refused(
      "select list_sort([2, 1], 'bogus') from t where i = 1",
      "list_sort with BOGUS is not supported",
      tables,
    )
    refused(
      "select list_sort([2, 1], 'ASC', 'bogus') from t where i = 1",
      "list_sort with BOGUS is not supported",
      tables,
    )
    refused(
      "select list_reverse_sort([1, 3], 'ASC') from t where i = 1",
      "list_reverse_sort with ASC is not supported",
      tables,
    )
    refused(
      "select list_distinct([[1], [1]]) from t where i = 1",
      "list_distinct of List(List(Int32)) is not supported",
      tables,
    )
    refused(
      "select list_unique(i) from t where i = 1",
      "list_unique of Int32 is not supported",
      tables,
    )
    refused(
      "select list_grade_up([[2], [1]]) from t where i = 1",
      "list_grade_up of List(List(Int32)) is not supported",
      tables,
    )
  }
