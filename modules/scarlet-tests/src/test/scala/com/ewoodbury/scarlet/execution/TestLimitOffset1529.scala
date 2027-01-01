package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** `ORDER BY ... LIMIT n OFFSET m` keeps the top `n + m` rows and drops the first `m`. Every
  * query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the
  * DuckDB oracle on the same tables.
  */
final class TestLimitOffset1529 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array(5, 3, 0, 1, 4, 2, 0), Array(true, true, false, true, true, true, true)),
      WideInput.ints("v", Array(50, 30, 0, 10, 40, 20, 70)),
      WideInput.ints("w", Array(1, 2, 3, 4, 5, 6, 7)),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t)

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "LIMIT with OFFSET" should "keep the top n + m and drop the first m" in {
    agree("select k, v from t order by k asc limit 2 offset 1")
    agree("select k, v from t order by k desc limit 2 offset 1")
    agree("select k, v from t order by k asc, v desc limit 3 offset 2")
    agree("select k, v from t order by v asc limit 2 offset 0")
    agree("select k, v from t order by v asc limit 2 offset 4")
  }

  "LIMIT 0 and an offset past the end" should "agree with DuckDB" in {
    agree("select k, v from t order by v asc limit 0")
    agree("select k, v from t order by v asc limit 0 offset 3")
    agree("select k, v from t order by v asc limit 2 offset 99")
    agree("select k, v from t order by v asc limit 10 offset 99")
    agree("select k, v from t order by v asc offset 3")
  }

  "ties" should "keep the first m dropped, in order" in {
    // k has two 3s in the v sense: rows with k = 2 and 2? Use v as the tie-breaker key set.
    agree("select k, v from t order by k asc, v asc limit 2 offset 2")
    agree("select k, v from t order by k asc, v desc limit 2 offset 2")
  }

  "NULL order keys" should "agree with DuckDB" in {
    agree("select k, v from t order by k asc limit 3 offset 1")
    agree("select k, v from t order by k desc limit 3 offset 1")
    agree("select k, v from t order by k asc limit 2 offset 5")
    agree("select k, v from t order by k desc limit 2 offset 5")
  }

  "LIMIT with OFFSET under a filter" should "agree with DuckDB" in {
    agree("select k, v from t where v > 15 order by v asc limit 2 offset 1")
    agree("select k, v from t where v > 15 order by v desc limit 2 offset 2")
    agree("select k, v from t where k is not null order by k asc limit 2 offset 2")
  }

  "an empty input" should "agree with DuckDB" in {
    agree("select k, v from t where v > 1000 order by v asc limit 2 offset 1")
    agree("select k, v from t where v > 1000 order by v asc limit 0 offset 0")
  }

end TestLimitOffset1529
