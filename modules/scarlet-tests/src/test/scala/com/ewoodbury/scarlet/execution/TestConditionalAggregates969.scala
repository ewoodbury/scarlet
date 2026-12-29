package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 969: conditional aggregates against the DuckDB oracle through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle):
 * SUM/COUNT/AVG/MIN/MAX over CASE expressions, `COUNT(CASE WHEN ... THEN 1 END)`, aggregate
 * `FILTER (WHERE ...)` with and without `GROUP BY`, `FILTER` together with `DISTINCT`, and these
 * in `HAVING` and `ORDER BY`. NULLs, empty inputs, and duplicate keys are included. Gaps that the
 * binder refuses by name are pinned with `refused`/`refusedAtCollect` and recorded in the
 * assignment's Results rather than dropped.
 */
final class TestConditionalAggregates969 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "s" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2, 3, 4, 5, 6, 7, 8), Array.fill(8)(true)),
        WideInput.nullableStrings(
          "region",
          Array("eu", "eu", "eu", "us", "us", "us", "us", "eu"),
          Array.fill(8)(true),
        ),
        WideInput.nullableInts(
          "amt",
          Array(10, 20, 0, 30, 40, 5, 15, 25),
          Array(true, true, false, true, true, true, true, true),
        ),
        WideInput.nullableInts("qty", Array(1, 2, 3, 4, 5, 6, 7, 8), Array.fill(8)(true)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("region", Array[String](), Array.emptyBooleanArray),
        WideInput.nullableInts("amt", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("qty", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  /**
   * Ungrouped `sum`/`count` return [[QueryResult.Value]] (a `Long`), not rows, so compare the
   * columnar and row paths against the DuckDB oracle directly.
   */
  private def longScalar(sql: String, expected: Long): Unit =
    def run(columnar: Boolean): Option[Long] =
      EngineConfig.set(EngineConfig.get.copy(optimize = true, columnarExecution = columnar))
      Sql.run(sql, tables) match
        case QueryResult.Value(value, _) => value
        case QueryResult.Rows(_) => fail(s"expected a scalar value for $sql")
    run(true) shouldBe Some(expected)
    run(false) shouldBe Some(expected)
    DuckConformance.query(sql, tables) shouldBe List(Vector(Cell.Int64(expected)))

  "sum over case" should "ignore rows the case leaves null" in {
    longScalar("select sum(case when amt > 15 then amt end) as t from s", 115L)
  }

  "count over case" should "count rows the case fires for" in {
    longScalar("select count(case when amt > 15 then 1 end) as n from s", 4L)
  }

  "avg over case" should "average only the fired rows" in {
    val _ = agreePaths(
      "select avg(case when region = 'us' then amt end) as a from s",
      List(Vector(Cell.Float64(22.5))),
      tables,
    )
  }

  "min and max over case" should "bound only the fired rows" in {
    val _ = agreePaths(
      "select min(case when amt > 15 then amt end) as lo, max(case when amt > 15 then amt end) as hi from s",
      List(Vector(Cell.Int32(20), Cell.Int32(40))),
      tables,
    )
  }

  "group by" should "sum a case per region" in {
    val _ = agreePaths(
      "select region, sum(case when amt > 15 then amt end) as t from s group by region order by region",
      List(
        Vector(Cell.Utf8("eu"), Cell.Int64(45L)),
        Vector(Cell.Utf8("us"), Cell.Int64(70L)),
      ),
      tables,
    )
  }

  "group by" should "count a case per region" in {
    val _ = agreePaths(
      "select region, count(case when amt > 15 then 1 end) as n from s group by region order by region",
      List(
        Vector(Cell.Utf8("eu"), Cell.Int64(2L)),
        Vector(Cell.Utf8("us"), Cell.Int64(2L)),
      ),
      tables,
    )
  }

  "having" should "refuse an aggregate over a case" in {
    // DuckDB returns (us, 4) only: only us has case-sum > 50. SqlGroup
    // resolveAgg only admits plain aggregate arguments in HAVING. Recorded
    // in Results.
    refused(
      "select region, count(*) as n from s group by region " +
        "having sum(case when amt > 15 then amt end) > 50 order by region",
      "that function is not supported",
      tables,
    )
  }

  "order by" should "order groups by their case sum" in {
    val _ = agreePaths(
      "select region, sum(case when amt > 15 then amt end) as t from s group by region order by t desc",
      List(
        Vector(Cell.Utf8("us"), Cell.Int64(70L)),
        Vector(Cell.Utf8("eu"), Cell.Int64(45L)),
      ),
      tables,
    )
  }

  "sum over case" should "replace a null with zero" in {
    longScalar("select sum(case when amt is null then 0 else amt end) as t from s", 145L)
  }

  "count over case" should "count the null-amt rows" in {
    longScalar("select count(case when amt is null then 1 end) as n from s", 1L)
  }

  // Every FILTER form below is refused, never silently ignored: Calcite
  // parses `FILTER (WHERE ...)` as a window-function spec, and
  // SqlWindow.refuseExtras refuses it. DuckDB's expected results are in the
  // comments. Recorded in Results.
  "filter" should "refuse count with a filter" in {
    // DuckDB returns 4.
    refused(
      "select count(*) filter (where amt > 15) as n from s",
      "a window function is not supported",
      tables,
    )
  }

  "filter" should "refuse sum with a filter" in {
    // DuckDB returns 55.
    refused(
      "select sum(amt) filter (where region = 'eu') as t from s",
      "a window function is not supported",
      tables,
    )
  }

  "filter" should "refuse count with a filter per group" in {
    // DuckDB returns (eu, 2), (us, 2). The grouped binder refuses the
    // FILTER form before the window check, with its own message.
    refused(
      "select region, count(*) filter (where amt > 15) as n from s group by region order by region",
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
      tables,
    )
  }

  "filter" should "refuse count distinct with a filter" in {
    // DuckDB returns 3.
    refused(
      "select count(distinct amt) filter (where region = 'eu') as n from s",
      "a window function is not supported",
      tables,
    )
  }

  "filter" should "refuse count with a filter matching no rows" in {
    // DuckDB returns 0.
    refused(
      "select count(*) filter (where amt > 1000) as n from s",
      "a window function is not supported",
      tables,
    )
  }

  "filter" should "refuse sum with a filter over an empty input" in {
    // DuckDB returns NULL.
    refused(
      "select sum(amt) filter (where amt > 15) as t from empty",
      "a window function is not supported",
      tables,
    )
  }
