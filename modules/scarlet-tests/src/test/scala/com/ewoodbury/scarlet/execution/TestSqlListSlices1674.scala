package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput

/**
  * Assignment 1674: list slices `l[a:b]`, `l[a:b:s]`, and `list_slice(l, begin, end, step)`.
  * Slices are 1-based and inclusive at both ends; negative bounds count from the end. Each query
  * runs on the columnar path, with the row engine, and against DuckDB.
  */
final class TestSqlListSlices1674 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  it should "slice a literal list, inclusive at both ends" in {
    agree("select [1, 2, 3, 4, 5][2:4] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][1:5] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][3:3] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][4:2] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][-2:4] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][1:-2] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][-1:-1] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][10:20] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][-10:10] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][:2] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][0:2] from t where i = 1")
    agree("select [1, NULL, 3][1:2] from t where i = 1")
    agree("select [][1:2] from t where i = 1")
    agree("select ['a', 'b', 'c'][2:3] from t where i = 1")
  }

  it should "slice with a step, including a negative step" in {
    agree("select [1, 2, 3, 4, 5][1:5:2] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][1:5:3] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][5:1:-1] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][5:1:-2] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][2:5:-1] from t where i = 1")
    agree("select [1, 2, 3, 4, 5][-1:-5:-1] from t where i = 1")
  }

  it should "slice through list_slice" in {
    agree("select list_slice([1, 2, 3, 4, 5], 2, 4) from t where i = 1")
    agree("select list_slice([1, 2, 3, 4, 5], 1, 5, -1) from t where i = 1")
    agree("select list_slice([1, 2, 3, 4, 5], 1, 5, 2) from t where i = 1")
    agree("select list_slice([1, 2, 3], 2, 1) from t where i = 1")
    agree("select list_slice([1, 2, 3], -2, 3) from t where i = 1")
    agree("select list_slice([], 1, 2) from t where i = 1")
    agree("select list_slice([1, 2, 3], i, 3) from t where i = 2")
    agree("select list_slice([1, 2, 3], NULL, 2) from t where i = 1")
    agree("select list_slice([1, 2, 3], 1, NULL) from t where i = 1")
  }

  it should "slice a computed list with column bounds, and a null bound" in {
    agree("select list_value(i, i + 1, i + 2, i + 3, i + 4)[1:3] from t order by i")
    agree("select list_value(i, i + 1, i + 2, i + 3, i + 4)[1:i] from t order by i")
    agree("select list_value(i, i + 1, i + 2, i + 3, i + 4)[2:4] from t order by i")
    agree("select list_value(i, i + 1, i + 2)[-2:3] from t order by i")
    agree("select [i, i + 1, i + 2][1:2] from t order by i")
    agree("select list_slice(list_value(i, i + 1, i + 2, i + 3), i, 3) from t order by i")
    agree("select list_slice([1, 2, 3], NULL, 2) from t where i = 1")
    agree("select list_slice([1, 2, 3], 1, NULL) from t where i = 1")
    agree("select list_slice(NULL::INT[], 1, 2) from t where i = 1")
  }

  it should "refuse a step of 0 and an open-ended slice the parser rejects" in {
    refused("select [1, 2, 3][1:2:0] from t", "a slice step of 0", tables)
    refused("select list_slice([1, 2, 3], 1, 2, 0) from t", "a slice step of 0", tables)
    refused("select [1, 2, 3][1:2:3:4] from t", "a slice of a list is not supported", tables)
  }
