package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1676: list building functions over list literals, on the columnar and row paths
 * and against DuckDB. NULL handling, widening, and element types follow the DuckDB oracle.
 */
final class TestSqlListBuild1676 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  private val concats = Vector(
    "select list_concat([1, 2], [3]) from t where i = 1",
    "select list_concat([1], NULL) from t where i = 1",
    "select list_concat(NULL, [1]) from t where i = 1",
    "select list_concat(NULL, NULL) from t where i = 1",
    "select list_concat([1], [2], [3], NULL, [4]) from t where i = 1",
    "select list_concat(['a'], ['b']) from t where i = 1",
    "select list_concat([1, 2], [3.0]) from t where i = 1",
    "select list_concat([[1], [2]], [[3]]) from t where i = 1",
    "select list_concat([i], [i + 1]) from t order by i",
    "select list_concat([i], NULL, [i + 1]) from t order by i",
    "select [1, 2] || [3] from t where i = 1",
    "select [1, 2] || NULL::INT[] from t where i = 1",
    "select NULL::INT[] || [1] from t where i = 1",
    "select [1, 2] || NULL from t where i = 1",
    "select [i] || [i + 1] from t order by i",
  )

  private val appends = Vector(
    "select list_append([1, 2], 3) from t where i = 1",
    "select list_append([1, 2], NULL) from t where i = 1",
    "select list_append(NULL::INT[], 3) from t where i = 1",
    "select list_append([1, 2], 3.0) from t where i = 1",
    "select array_append([1, 2], 3) from t where i = 1",
    "select array_push_back([1, 2], 3) from t where i = 1",
    "select list_prepend(0, [1, 2]) from t where i = 1",
    "select list_prepend(NULL, [1, 2]) from t where i = 1",
    "select list_prepend(0, NULL::INT[]) from t where i = 1",
    "select array_prepend(0, [1, 2]) from t where i = 1",
    "select list_append([i], i + 1) from t order by i",
    "select list_prepend(i, [i + 1]) from t order by i",
    "select list_append(['a'], 'b') from t where i = 1",
  )

  private val flattens = Vector(
    "select flatten([[1, 2], [3]]) from t where i = 1",
    "select flatten([[1], NULL, [2, 3]]) from t where i = 1",
    "select flatten(NULL::INT[][]) from t where i = 1",
    "select flatten([]) from t where i = 1",
    "select flatten([[NULL], [1]]) from t where i = 1",
    "select flatten([['a'], ['b', 'c']]) from t where i = 1",
    "select flatten([[i], [i + 1]]) from t order by i",
  )

  private val resizes = Vector(
    "select list_resize([1, 2], 4) from t where i = 1",
    "select list_resize([1, 2], 1) from t where i = 1",
    "select list_resize([1, 2], 0) from t where i = 1",
    "select list_resize([1, 2], 4, 9) from t where i = 1",
    "select list_resize([1, 2], 1, 9) from t where i = 1",
    "select list_resize(NULL::INT[], 3) from t where i = 1",
    "select list_resize(NULL::INT[], 3, 9) from t where i = 1",
    "select list_resize([1, 2], NULL) from t where i = 1",
    "select list_resize([i, i + 1], 4) from t order by i",
    "select list_resize([i, i + 1], 1, 99) from t order by i",
  )

  private val reverses = Vector(
    "select list_reverse([1, 2, 3]) from t where i = 1",
    "select list_reverse(NULL::INT[]) from t where i = 1",
    "select list_reverse([]) from t where i = 1",
    "select array_reverse([1, 2, 3]) from t where i = 1",
    "select list_reverse([1, NULL, 3]) from t where i = 1",
    "select list_reverse([i, i + 1, i]) from t order by i",
  )

  private val repeats = Vector(
    "select repeat([1, 2], 3) from t where i = 1",
    "select repeat([1, 2], 0) from t where i = 1",
    "select repeat([1, 2], NULL) from t where i = 1",
    "select repeat(NULL::INT[], 2) from t where i = 1",
    "select repeat('ab', 2) from t where i = 1",
    "select repeat([i], i) from t order by i",
  )

  "list_concat and ||" should "agree with DuckDB on both paths" in {
    concats.foreach(agree)
  }

  "list_append and list_prepend" should "agree with DuckDB on both paths" in {
    appends.foreach(agree)
  }

  "flatten" should "agree with DuckDB on both paths" in {
    flattens.foreach(agree)
  }

  "list_resize" should "agree with DuckDB on both paths" in {
    resizes.foreach(agree)
  }

  "list_reverse" should "agree with DuckDB on both paths" in {
    reverses.foreach(agree)
  }

  "repeat" should "agree with DuckDB on both paths" in {
    repeats.foreach(agree)
  }

  it should "refuse non-lists, mixed families, and bad counts by name" in {
    refused(
      "select list_concat([1], 3) from t where i = 1",
      "list_concat of Int32 is not supported",
      tables,
    )
    refused(
      "select list_append(3, 1) from t where i = 1",
      "list_append of Int32 is not supported",
      tables,
    )
    refused(
      "select flatten([1, 2]) from t where i = 1",
      "flatten of List(Int32) is not supported",
      tables,
    )
    refused(
      "select flatten([1, 2]) from t where i = 1",
      "flatten of List(Int32) is not supported",
      tables,
    )
    refused(
      "select list_resize([1, 2], 'x') from t where i = 1",
      "list_resize of Utf8 is not supported",
      tables,
    )
    refused(
      "select list_append([1, 2], 'x') from t where i = 1",
      "list_append of Int32 and Utf8 is not supported",
      tables,
    )
    refused(
      "select [1, 2] || 3 from t where i = 1",
      "|| of List(Int32) and Int32 is not supported",
      tables,
    )
    refusedAtCollect(
      "select list_resize([1, 2], -1) from t where i = 1",
      "list_resize size -1 is negative",
      tables,
    )
    refusedAtCollect(
      "select repeat([1, 2], -1) from t where i = 1",
      "repeat count -1 is negative",
      tables,
    )
  }
