package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1175: explicit window frames over partitions with NULLs, ties and single-row
 * partitions, against DuckDB through [[SqlQueryCheck.duckPaths]]. Assignment 901 already covers
 * `ROWS` frames on a unique `id` order key; this suite adds `RANGE` frames (peer groups on tied
 * keys, offsets in key units), `COUNT` frames, frames ordered by a nullable key, partitions with a
 * NULL key, NULL aggregated values, and an empty input.
 *
 * `GROUPS` frames and `EXCLUDE` clauses do not parse, so they are refused by name.
 */
final class TestWindowFramesNullsTies1175 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def nints(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableInts(name, values, present)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
        nints(
          "g",
          Array(1, 1, 1, 1, 2, 2, 2, 2, 3, 1, 0, 2),
          Array(true, true, true, true, true, true, true, true, true, false, true, true),
        ),
        nints(
          "k",
          Array(10, 10, 20, 30, 10, 20, 20, 30, 5, 10, 10, 20),
          Array(true, true, true, true, true, true, true, true, true, true, false, true),
        ),
        WideInput.ints("v", Array(10, 20, 30, 40, 5, 15, 25, 35, 100, 50, 60, 70)),
      ),
      1,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.ints("g", Array(1, 1, 1, 1, 2, 2)),
        WideInput.ints("k", Array(10, 10, 20, 30, 10, 20)),
        nints("v", Array(10, 0, 30, 40, 5, 0), Array(true, false, true, true, true, false)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.empty[Int]),
        nints("g", Array.emptyIntArray, Array.emptyBooleanArray),
        nints("k", Array.emptyIntArray, Array.emptyBooleanArray),
        nints("v", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "sum rows between 1 preceding and 1 following" should "match DuckDB with tied keys" in {
    agree(
      "select id, sum(v) over (partition by g order by k rows between 1 preceding and 1 following) as s from t order by id",
    )
  }

  "sum range between unbounded preceding and current row" should "include peers" in {
    agree(
      "select id, sum(v) over (partition by g order by k range between unbounded preceding and current row) as s from t order by id",
    )
  }

  "sum range between 1 preceding and 1 following" should "use key units" in {
    agree(
      "select id, sum(v) over (partition by g order by k range between 1 preceding and 1 following) as s from t order by id",
    )
  }

  "sum range between unbounded preceding and unbounded following" should "cover the partition" in {
    agree(
      "select id, sum(v) over (partition by g order by k range between unbounded preceding and unbounded following) as s from t order by id",
    )
  }

  "sum range between 10 preceding and 10 following" should "use key units" in {
    agree(
      "select id, sum(v) over (partition by g order by k range between 10 preceding and 10 following) as s from t order by id",
    )
  }

  "count rows between 1 preceding and current row" should "match DuckDB" in {
    agree(
      "select id, count(*) over (partition by g order by k rows between 1 preceding and current row) as c from t order by id",
    )
  }

  "count rows between unbounded preceding and unbounded following" should "count the partition" in {
    agree(
      "select id, count(*) over (partition by g order by k rows between unbounded preceding and unbounded following) as c from t order by id",
    )
  }

  "avg rows between current row and 1 following" should "match DuckDB" in {
    agree(
      "select id, avg(v) over (partition by g order by k rows between current row and 1 following) as a from t order by id",
    )
  }

  "min range between unbounded preceding and current row" should "match DuckDB" in {
    agree(
      "select id, min(v) over (partition by g order by k range between unbounded preceding and current row) as m from t order by id",
    )
  }

  "max range between 1 preceding and 1 following" should "match DuckDB" in {
    agree(
      "select id, max(v) over (partition by g order by k range between 1 preceding and 1 following) as m from t order by id",
    )
  }

  "frames without a partition" should "match DuckDB with a null order key" in {
    agree(
      "select id, sum(v) over (order by k rows between 1 preceding and 1 following) as s from t order by id",
    )
    agree(
      "select id, sum(v) over (order by k range between unbounded preceding and current row) as s from t order by id",
    )
  }

  "frames ordered by the value column" should "match DuckDB" in {
    agree(
      "select id, sum(v) over (partition by g order by v rows between 1 preceding and current row) as s from t order by id",
    )
  }

  "sum rows between 2 preceding and 2 following" should "match DuckDB" in {
    agree(
      "select id, sum(v) over (partition by g order by k rows between 2 preceding and 2 following) as s from t order by id",
    )
  }

  "frames over null aggregated values" should "skip the nulls" in {
    agree(
      "select id, sum(v) over (partition by g order by k rows between 1 preceding and current row) as s from u order by id",
    )
    agree(
      "select id, avg(v) over (partition by g order by k rows between unbounded preceding and current row) as a from u order by id",
    )
    agree(
      "select id, count(v) over (partition by g order by k rows between 1 preceding and current row) as c from u order by id",
    )
    agree(
      "select id, min(v) over (partition by g order by k rows between 1 preceding and 1 following) as m from u order by id",
    )
  }

  "frames over an empty table" should "return no rows" in {
    agree(
      "select id, sum(v) over (partition by g order by k rows between 1 preceding and current row) as s from empty order by id",
    )
  }

  "groups frames" should "be refused by name" in {
    refused(
      "select id, sum(v) over (partition by g order by k groups between 1 preceding and current row) as s from u order by id",
      "groups",
      tables,
    )
  }

  "exclude clauses" should "be refused by name" in {
    refused(
      "select id, sum(v) over (partition by g order by k range between unbounded preceding and current row exclude current row) as s from u order by id",
      "EXCLUDE",
      tables,
    )
    refused(
      "select id, sum(v) over (partition by g order by k rows between 1 preceding and current row exclude ties) as s from u order by id",
      "EXCLUDE",
      tables,
    )
  }
