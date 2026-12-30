package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1162: correlated `EXISTS` and `NOT EXISTS` over NULL-bearing correlation and inner
 * columns, against DuckDB through [[SqlQueryCheck.duckPaths]]. Single-key equality, `IS NULL` /
 * `IS NOT NULL` and threshold filters on the nullable inner column, `AND` with an outer predicate,
 * an empty inner table, and a `<>` residual all agree. Assignment 994 already pins single-key
 * inequality and `OR` residuals and assignment 1042 pins string keys, `HAVING` and derived tables,
 * so those shapes are not repeated.
 *
 * Multi-key correlation, inner aggregates and an outer `OR` around the `EXISTS` are refused by
 * name: the binder only takes one outer column, an aggregate inside an `EXISTS` is rejected, and
 * the outer predicate does not carry an `EXISTS` through a disjunction. DuckDB answers all of
 * those, so they stay refused rather than wrong.
 */
final class TestExistsNullCorrelation1162 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def nints(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableInts(name, values, present)

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        nints(
          "k",
          Array(1, 1, 2, 2, 3, 1, 0, 2),
          Array(true, true, true, true, true, false, true, true),
        ),
        nints("z", Array(10, 20, 10, 20, 10, 10, 10, 0), Array.fill(8)(true)),
        WideInput.ints("amt", Array(10, 20, 15, 25, 5, 30, 15, 12)),
      ),
      1,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        nints(
          "k",
          Array(1, 1, 2, 2, 3, 1, 0, 2),
          Array(true, true, true, true, true, true, false, true),
        ),
        nints("z", Array(10, 20, 10, 20, 10, 10, 99, 20), Array.fill(8)(true)),
        nints(
          "v",
          Array(5, 15, 20, 25, 10, 20, 10, 0),
          Array(true, true, true, true, true, true, true, false),
        ),
        WideInput.ints("w", Array(100, 200, 300, 400, 500, 600, 700, 800)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        nints("k", Array.emptyIntArray, Array.emptyBooleanArray),
        nints("z", Array.emptyIntArray, Array.emptyBooleanArray),
        nints("v", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "exists on one key" should "match DuckDB" in {
    agree("select a.id from a where exists (select 1 from b where b.k = a.k) order by a.id")
  }

  "not exists on one key" should "match DuckDB" in {
    agree("select a.id from a where not exists (select 1 from b where b.k = a.k) order by a.id")
  }

  "exists with a threshold on the nullable inner column" should "match DuckDB" in {
    agree(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.v > 10) order by a.id",
    )
    agree(
      "select a.id from a where not exists (select 1 from b where b.k = a.k and b.v > 10) order by a.id",
    )
  }

  "exists with is null on the nullable inner column" should "match DuckDB" in {
    agree(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.v is null) order by a.id",
    )
  }

  "exists with is not null on the nullable inner column" should "match DuckDB" in {
    agree(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.v is not null) order by a.id",
    )
  }

  "exists combined with an outer predicate by and" should "match DuckDB" in {
    agree(
      "select a.id from a where exists (select 1 from b where b.k = a.k) and a.amt > 12 order by a.id",
    )
  }

  "exists over an empty inner table" should "match DuckDB" in {
    agree(
      "select a.id from a where exists (select 1 from empty where empty.k = a.k) order by a.id",
    )
    agree(
      "select a.id from a where not exists (select 1 from empty where empty.k = a.k) order by a.id",
    )
  }

  "exists with a not-equal residual" should "match DuckDB" in {
    agree(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.v <> a.amt) order by a.id",
    )
  }

  "exists with a residual comparing two inner columns" should "match DuckDB" in {
    agree(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.w > b.v * 10) order by a.id",
    )
  }

  "exists on two correlation keys" should "be refused by name" in {
    refused(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.z = a.z) order by a.id",
      "exists needs one outer column",
      tables,
    )
    refused(
      "select a.id from a where not exists (select 1 from b where b.k = a.k and b.z = a.z) order by a.id",
      "exists needs one outer column",
      tables,
    )
    refused(
      "select a.id from a where exists (select 1 from empty where empty.k = a.k and empty.z = a.z) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  "exists on two keys with an inner filter" should "be refused by name" in {
    refused(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.z = a.z and b.v > 10) order by a.id",
      "exists needs one outer column",
      tables,
    )
    refused(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.z = a.z and b.v is null) order by a.id",
      "exists needs one outer column",
      tables,
    )
    refused(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.z = a.z and b.w > a.amt) order by a.id",
      "exists needs one outer column",
      tables,
    )
  }

  "an aggregate inside exists" should "be refused by name" in {
    refused(
      "select a.id from a where exists (select count(*) from b where b.k = a.k) order by a.id",
      "exists does not aggregate",
      tables,
    )
  }

  "group by and having inside exists" should "be refused by name" in {
    refused(
      "select a.id from a where exists (select 1 from b where b.k = a.k group by b.k having count(*) >= 2) order by a.id",
      "that SQL syntax is not supported",
      tables,
    )
    refused(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.z = a.z group by b.k, b.z having count(*) >= 2) order by a.id",
      "that SQL syntax is not supported",
      tables,
    )
    refused(
      "select a.id from a where exists (select 1 from b where b.k = a.k and b.z = a.z group by b.k having sum(b.v) > 20) order by a.id",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "exists under an outer or" should "be refused by name" in {
    refused(
      "select a.id from a where (exists (select 1 from b where b.k = a.k and b.z = a.z) or a.amt > 28) order by a.id",
      "EXISTS is not supported",
      tables,
    )
    refused(
      "select a.id from a where (not exists (select 1 from b where b.k = a.k and b.z = a.z) or a.amt > 28) order by a.id",
      "EXISTS is not supported",
      tables,
    )
  }
