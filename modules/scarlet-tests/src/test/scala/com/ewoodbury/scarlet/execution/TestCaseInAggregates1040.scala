package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1040: searched and simple `CASE` inside `SUM`/`COUNT`/`AVG`/`MIN`/`MAX`, as GROUP BY
 * keys and in HAVING, after joins, with NULL branches and missing ELSE, compared against DuckDB
 * through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 * An empty input and duplicate group keys are included.
 *
 * Every probe query agrees with DuckDB except CASE inside an aggregate in HAVING, which is refused
 * by name (`that function is not supported`) and pinned with `refused`; the admitting file
 * `SqlGroup` is reserved until `fix/lead-launch-answers` is merged. DuckDB's expected rows for the
 * refusals are recorded in the assignment's Results.
 */
final class TestCaseInAggregates1040 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  /**
   * Ungrouped `sum` returns [[QueryResult.Value]] (a `Long`), not rows, so compare the columnar
   * and row paths against the DuckDB oracle directly.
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

  "sum over a searched case" should "ignore rows the case leaves null" in {
    agree(
      "select region, sum(case when amt > 15 then amt end) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(45L)), Vector(Cell.Utf8("us"), Cell.Int64(70L))),
    )
  }

  "count over a searched case" should "count only the fired rows" in {
    agree(
      "select region, count(case when amt > 15 then 1 end) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(2L)), Vector(Cell.Utf8("us"), Cell.Int64(2L))),
    )
  }

  "avg over a searched case" should "be null when no row fires" in {
    agree(
      "select region, avg(case when region = 'us' then amt end) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Null), Vector(Cell.Utf8("us"), Cell.Float64(22.5))),
    )
  }

  "min and max over searched cases" should "bound only the fired rows" in {
    agree(
      "select region, min(case when qty >= 4 then amt end), max(case when qty < 4 then amt end) " +
        "from s group by region order by region",
      List(
        Vector(Cell.Utf8("eu"), Cell.Int32(25), Cell.Int32(20)),
        Vector(Cell.Utf8("us"), Cell.Int32(5), Cell.Null),
      ),
    )
  }

  "sum over a simple case" should "use the else branch for unmatched values" in {
    agree(
      "select region, sum(case amt when 10 then 100 when 20 then 200 else 0 end) " +
        "from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(300L)), Vector(Cell.Utf8("us"), Cell.Int64(0L))),
    )
  }

  "count over a simple case without else" should "count only the matched rows" in {
    agree(
      "select region, count(case amt when 20 then 1 end) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(1L)), Vector(Cell.Utf8("us"), Cell.Int64(0L))),
    )
  }

  "group by a searched case" should "form one group per branch" in {
    agree(
      "select case when region = 'us' then 'US' else 'EU' end as r, count(*) from s " +
        "group by r order by r",
      List(Vector(Cell.Utf8("EU"), Cell.Int64(4L)), Vector(Cell.Utf8("US"), Cell.Int64(4L))),
    )
  }

  "group by a case on null" should "separate the NULL rows" in {
    agree(
      "select case when amt is null then 'none' else 'some' end as n, sum(amt) from s " +
        "group by n order by n",
      List(Vector(Cell.Utf8("none"), Cell.Null), Vector(Cell.Utf8("some"), Cell.Int64(145L))),
    )
  }

  "group by a case on a computed threshold" should "average per branch" in {
    agree(
      "select case when qty > 4 then 'big' else 'small' end as k, avg(qty) from s " +
        "group by k order by k",
      List(
        Vector(Cell.Utf8("big"), Cell.Float64(6.5)),
        Vector(Cell.Utf8("small"), Cell.Float64(2.5)),
      ),
    )
  }

  "group by a simple case without else" should "form a null group for unmatched values" in {
    agree(
      "select case qty when 1 then 'one' when 2 then 'two' end as k, count(*) from s " +
        "group by k order by k",
      List(
        Vector(Cell.Utf8("one"), Cell.Int64(1L)),
        Vector(Cell.Utf8("two"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(6L)),
      ),
    )
  }

  "order by a case sum" should "sort groups by the aggregate" in {
    agree(
      "select region, sum(case when amt > 15 then amt end) as t from s group by region " +
        "order by sum(case when amt > 15 then amt end) desc",
      List(Vector(Cell.Utf8("us"), Cell.Int64(70L)), Vector(Cell.Utf8("eu"), Cell.Int64(45L))),
    )
  }

  "a case over a joined column" should "compare against the joined value" in {
    agree(
      "select s.region, sum(case when s.amt > t.w then s.amt else t.w end) " +
        "from s join t on t.k = s.id group by s.region order by s.region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(45L)), Vector(Cell.Utf8("us"), Cell.Int64(85L))),
    )
  }

  "group by a case after a join" should "form one group per branch" in {
    agree(
      "select case when s.region = 'us' then 'US' else 'EU' end as r, count(*) " +
        "from s join t on t.k = s.id group by r order by r",
      List(Vector(Cell.Utf8("EU"), Cell.Int64(4L)), Vector(Cell.Utf8("US"), Cell.Int64(4L))),
    )
  }

  "an empty input" should "publish no groups" in {
    agree(
      "select region, sum(case when amt > 15 then amt end) from empty group by region order by region",
      List.empty,
    )
  }

  "an ungrouped sum over a case" should "return one scalar" in {
    longScalar("select sum(case when qty = 3 then 99 else qty end) from s", 132L)
  }

  "avg over a case substituting null" should "average with the NULL replaced" in {
    agree(
      "select region, avg(case when amt is null then 0 else amt end) from s group by region order by region",
      List(
        Vector(Cell.Utf8("eu"), Cell.Float64(13.75)),
        Vector(Cell.Utf8("us"), Cell.Float64(22.5)),
      ),
    )
  }

  "count over a case returning zero" should "count the zero rows too" in {
    agree(
      "select region, count(case when amt is null then 1 else 0 end) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(4L)), Vector(Cell.Utf8("us"), Cell.Int64(4L))),
    )
  }

  "min over a case" should "be null when no row fires" in {
    agree(
      "select region, min(case when region = 'eu' then amt end) from s group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int32(10)), Vector(Cell.Utf8("us"), Cell.Null)),
    )
  }

  "having over a case sum" should "be refused by name" in {
    // DuckDB returns (us, 70) only: only us has case-sum > 50.
    refused(
      "select region, sum(case when amt > 15 then amt end) as t from s group by region " +
        "having sum(case when amt > 15 then amt end) > 50 order by region",
      "that function is not supported",
      tables,
    )
  }

  "having over a case count" should "be refused by name" in {
    // DuckDB returns (eu, 1) only: only eu has a NULL-amt row.
    refused(
      "select region, count(case when amt is null then 1 end) as c from s group by region " +
        "having count(case when amt is null then 1 end) > 0 order by region",
      "that function is not supported",
      tables,
    )
  }
