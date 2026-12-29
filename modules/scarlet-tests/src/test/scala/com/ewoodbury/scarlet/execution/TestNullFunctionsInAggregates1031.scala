package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1031: `COALESCE`, `NULLIF`, `IFNULL` and searched `CASE` inside `SUM`, `MIN`,
 * `MAX`, `AVG` and `COUNT`, with HAVING and ORDER BY, over grouped and joined inputs with
 * NULL-heavy columns, compared against DuckDB through [[SqlQueryCheck.agreePaths]] (optimize
 * on and off, the row path, and the DuckDB oracle). Duplicate group keys, an empty input and a
 * NULL beside zero values are included.
 *
 * Three shapes are refused by name instead of answered, and are pinned with `refused` rather
 * than dropped: a function inside an aggregate in HAVING (the binder admits only plain
 * aggregate arguments there), `ORDER BY` on an `avg` aggregate, and HAVING on a select alias.
 * Their DuckDB answers are recorded in the assignment's Results for the lead; the files that
 * would admit them (`SqlGroup`, `SqlOrder`, `SqlFinish`) are reserved until
 * `fix/lead-launch-answers` is merged.
 */
final class TestNullFunctionsInAggregates1031 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "s" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableStrings(
          "region",
          Array("eu", "eu", "eu", "us", "us", "us", "us", "eu"),
          Array.fill(8)(true),
        ),
        // Row 3 is NULL: the stored 0 must not be read as a value.
        WideInput.nullableInts(
          "amt",
          Array(10, 20, 0, 30, 40, 5, 15, 25),
          Array(true, true, false, true, true, true, true, true),
        ),
        WideInput.ints("qty", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      ),
      1,
    ),
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableInts(
          "w",
          Array(0, 5, 0, 7, 9, 0, 3, 11),
          Array(false, true, false, true, true, false, true, true),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.emptyIntArray),
        WideInput.nullableStrings("region", Array[String](), Array.emptyBooleanArray),
        WideInput.nullableInts("amt", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.ints("qty", Array.emptyIntArray),
      ),
      1,
    ),
  )

  private def agree(sql: String, expected: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, expected, tables)

  /** Ungrouped `sum`/`count` return [[QueryResult.Value]] (a `Long`), not rows, so compare
    * the columnar and row paths against the DuckDB oracle directly. */
  private def longScalar(sql: String, expected: Long): Unit =
    def run(columnar: Boolean): Option[Long] =
      EngineConfig.set(EngineConfig.get.copy(optimize = true, columnarExecution = columnar))
      Sql.run(sql, tables) match
        case QueryResult.Value(value, _) => value
        case QueryResult.Rows(_) => fail(s"expected a scalar value for $sql")
    run(true) shouldBe Some(expected)
    run(false) shouldBe Some(expected)
    DuckConformance.query(sql, tables) shouldBe List(Vector(Cell.Int64(expected)))

  "sum over coalesce" should "replace the NULL with zero" in {
    agree(
      "select region, sum(coalesce(amt, 0)) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(55L)), Vector(Cell.Utf8("us"), Cell.Int64(90L))),
    )
  }

  "count over coalesce" should "count every row once the NULL is replaced" in {
    agree(
      "select region, count(coalesce(amt, -1)) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(4L)), Vector(Cell.Utf8("us"), Cell.Int64(4L))),
    )
  }

  "count over nullif" should "skip the value turned NULL" in {
    agree(
      "select region, count(nullif(amt, 20)) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(2L)), Vector(Cell.Utf8("us"), Cell.Int64(4L))),
    )
  }

  "sum over nullif" should "skip the value turned NULL" in {
    agree(
      "select region, sum(nullif(amt, 20)) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(35L)), Vector(Cell.Utf8("us"), Cell.Int64(90L))),
    )
  }

  "avg over coalesce" should "average with the NULL replaced by zero" in {
    agree(
      "select region, avg(coalesce(amt, 0)) from s group by region order by region",
      List(
        Vector(Cell.Utf8("eu"), Cell.Float64(13.75)),
        Vector(Cell.Utf8("us"), Cell.Float64(22.5)),
      ),
    )
  }

  "min and max over ifnull" should "bound the replaced values" in {
    agree(
      "select region, min(ifnull(amt, 0)), max(ifnull(amt, 999)) from s group by region order by region",
      List(
        Vector(Cell.Utf8("eu"), Cell.Int32(0), Cell.Int32(999)),
        Vector(Cell.Utf8("us"), Cell.Int32(5), Cell.Int32(40)),
      ),
    )
  }

  "sum over case" should "substitute the NULL branch" in {
    agree(
      "select region, sum(case when amt is null then -1 else amt end) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(54L)), Vector(Cell.Utf8("us"), Cell.Int64(90L))),
    )
  }

  "count over case" should "count only the NULL branch" in {
    agree(
      "select region, count(case when amt is null then 1 end) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(1L)), Vector(Cell.Utf8("us"), Cell.Int64(0L))),
    )
  }

  "sum over a multi-branch case" should "keep every branch's value" in {
    agree(
      "select region, sum(case when amt > 15 then amt when amt is null then 0 else amt end) " +
        "from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(55L)), Vector(Cell.Utf8("us"), Cell.Int64(90L))),
    )
  }

  "having over a plain sum" should "filter groups" in {
    agree(
      "select region, sum(amt) as t from s group by region having sum(amt) > 50 order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(55L)), Vector(Cell.Utf8("us"), Cell.Int64(90L))),
    )
  }

  "order by a coalesce sum" should "sort groups by the aggregate" in {
    agree(
      "select region, sum(coalesce(amt, 0)) as t from s group by region order by sum(coalesce(amt, 0)) desc",
      List(Vector(Cell.Utf8("us"), Cell.Int64(90L)), Vector(Cell.Utf8("eu"), Cell.Int64(55L))),
    )
  }

  "coalesce over a joined column" should "fall back to the joined value" in {
    agree(
      "select s.region, sum(coalesce(s.amt, t.w)) from s join t on t.k = s.id " +
        "group by s.region order by s.region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(55L)), Vector(Cell.Utf8("us"), Cell.Int64(90L))),
    )
  }

  "an empty input" should "publish no groups" in {
    agree(
      "select region, sum(coalesce(amt, 0)) from empty group by region order by region",
      List.empty,
    )
  }

  "an ungrouped sum over coalesce" should "return one scalar" in {
    longScalar("select sum(coalesce(amt, 0)) from s", 145L)
  }

  "an ungrouped avg over coalesce" should "return one row" in {
    agree("select avg(coalesce(amt, 0)) from s", List(Vector(Cell.Float64(18.125))))
  }

  "having over a coalesce sum" should "be refused by name" in {
    // DuckDB returns (eu, 55), (us, 90): both groups pass > 50. SqlGroup's HAVING
    // admission only admits plain aggregate arguments; SqlGroup is reserved.
    refused(
      "select region, sum(coalesce(amt, 0)) as t from s group by region " +
        "having sum(coalesce(amt, 0)) > 50 order by region",
      "that function is not supported",
      tables,
    )
  }

  "having over a nullif count" should "be refused by name" in {
    // DuckDB returns (eu, 2), (us, 4): both groups pass >= 2.
    refused(
      "select region, count(nullif(amt, 20)) as c from s group by region " +
        "having count(nullif(amt, 20)) >= 2 order by region",
      "that function is not supported",
      tables,
    )
  }

  "having over a case sum" should "be refused by name" in {
    // DuckDB returns (us, 4) only: only us has case-sum > 50.
    refused(
      "select region, sum(case when amt is null then 0 else amt end) as t from s group by region " +
        "having sum(case when amt is null then 0 else amt end) > 50 order by region",
      "that function is not supported",
      tables,
    )
  }

  "order by an avg aggregate" should "be refused by name" in {
    // DuckDB returns (us, 22.5), (eu, 13.75). ORDER BY on an avg aggregate is refused;
    // SqlOrder/SqlFinish are reserved.
    refused(
      "select region, avg(coalesce(amt, 0)) as a from s group by region order by avg(coalesce(amt, 0)) desc",
      "ORDER BY is not supported",
      tables,
    )
  }

  "having over a select alias" should "be refused by name" in {
    // DuckDB returns (eu, 55), (us, 90): both groups pass > 50.
    refused(
      "select region, sum(amt) as t from s group by region having t > 50 order by region",
      "that SQL syntax is not supported",
      tables,
    )
  }
