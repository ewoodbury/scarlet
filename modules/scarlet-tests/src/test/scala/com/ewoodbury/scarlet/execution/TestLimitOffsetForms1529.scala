package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

final class TestLimitOffsetForms1529 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.ints("k", Array(5, 3, 0, 1, 4, 2)), WideInput.ints("v", Array(50, 30, 0, 10, 40, 20))),
    2,
  )
  private val tables: Map[String, Dataset[Row]] = Map("t" -> t)

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "fetch forms" should "agree" in {
    agree("select k, v from t order by v asc fetch first 2 rows only offset 1")
    agree("select k, v from t order by v asc offset 1 rows fetch first 2 rows only")
    agree("select k, v from t order by v asc fetch next 2 rows only")
    agree("select k, v from t order by v asc offset 2 fetch first 1 row only")
  }

  "offset rows suffix" should "agree" in {
    agree("select k, v from t order by v asc limit 2 offset 1 rows")
    agree("select k, v from t order by v asc offset 1 rows limit 2")
    agree("select k, v from t order by v asc fetch first 2 rows only offset 1 rows")
  }

  "offset alone and limit all" should "agree" in {
    agree("select k, v from t order by v asc offset 3")
    agree("select k, v from t order by v asc limit all offset 2")
    agree("select k, v from t order by v asc limit null offset 2")
  }

end TestLimitOffsetForms1529
