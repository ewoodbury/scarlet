package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * `GROUP BY` on expression keys, verified with [[SqlQueryCheck.agreePaths]] (all paths plus the
 * DuckDB oracle, with exact expected cells), including null keys and `HAVING` on the key. Test
 * only; refusals are recorded as `pending` findings, not engine changes.
 */
final class TestGroupByExpressionKeys926 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val ints: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts(
            "k",
            Array(1, 2, 1, 2, 0, 2),
            Array(true, true, true, true, false, true),
          ),
          WideInput.nullableInts("v", Array(10, 20, 30, 40, 50, 60), Array.fill(6)(true)),
          WideInput.nullableStrings(
            "s",
            Array("hello", "world", "hello", "world", "x", "world"),
            Array.fill(6)(true),
          ),
          WideInput.nullableDates(
            "d",
            Array(
              DateRule.parseDay("2024-01-07").get,
              DateRule.parseDay("2024-01-08").get,
              DateRule.parseDay("2024-01-07").get,
              DateRule.parseDay("2024-01-08").get,
              0,
              DateRule.parseDay("2024-01-08").get,
            ),
            Array(true, true, true, true, false, true),
          ),
        ),
        2,
      ),
    )

  "an arithmetic expression key" should "agree with DuckDB, nulls in one group" in {
    val expected = List(
      Vector(Cell.Int32(2), Cell.Int64(2L)),
      Vector(Cell.Int32(3), Cell.Int64(3L)),
      Vector(Cell.Null, Cell.Int64(1L)),
    )
    agreePaths("select k + 1 as m, count(*) as c from w group by k + 1 order by m", expected, ints)
  }

  "grouping by an alias of an expression key" should "agree with DuckDB" in {
    val expected = List(
      Vector(Cell.Int32(2), Cell.Int64(2L)),
      Vector(Cell.Int32(3), Cell.Int64(3L)),
      Vector(Cell.Null, Cell.Int64(1L)),
    )
    agreePaths("select k + 1 as m, count(*) as c from w group by m order by m", expected, ints)
  }

  "a substring expression key" should "agree with DuckDB" in {
    val expected = List(
      Vector(Cell.Utf8("h"), Cell.Int64(2L)),
      Vector(Cell.Utf8("w"), Cell.Int64(3L)),
      Vector(Cell.Utf8("x"), Cell.Int64(1L)),
    )
    agreePaths(
      "select substr(s, 1, 1) as f, count(*) as c from w group by substr(s, 1, 1) order by f",
      expected,
      ints,
    )
  }

  "an ordinal key" should "agree with DuckDB, nulls in one group" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int64(3L)),
      Vector(Cell.Null, Cell.Int64(1L)),
    )
    agreePaths("select k, count(*) as c from w group by 1 order by 1", expected, ints)
  }

  "a date-part expression key" should "group the null date together" in {
    // Values agree; `samePaths` plus pinned `Int32` expected, because DuckDB returns `year`
    // as `Int64` while Scarlet returns `Int32`.
    val expected = List(
      Vector(Cell.Int32(2024), Cell.Int64(5L)),
      Vector(Cell.Null, Cell.Int64(1L)),
    )
    val (columnar, _) =
      samePaths("select year(d) as y, count(*) as c from w group by year(d) order by y", ints)
    columnar shouldBe expected
  }

  "HAVING on a plain key" should "agree with DuckDB" in {
    val expected = List(Vector(Cell.Int32(2), Cell.Int64(3L)))
    agreePaths("select k, count(*) as c from w group by k having k > 1 order by k", expected, ints)
  }

  "a modulo expression key" should "agree with DuckDB" in {
    // Finding: `k % 2` as a group key is refused ("that SQL syntax is not supported");
    // DuckDB returns groups 0, 1, and null. Test-only assignment, so no engine change.
    pending
    agreePaths(
      "select k % 2 as m, count(*) as c, sum(v) as s from w group by k % 2 order by m",
      List(
        Vector(Cell.Int32(0), Cell.Int64(3L), Cell.Int64(120L)),
        Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(40L)),
        Vector(Cell.Null, Cell.Int64(1L), Cell.Int64(50L)),
      ),
      ints,
    )
  }

  "a CASE expression key" should "agree with DuckDB" in {
    // Finding: a CASE as a group key is refused ("a grouped select lists the keys, then
    // count, sum, min, max, and count(distinct)"); DuckDB groups 'big' and 'small'.
    pending
    agreePaths(
      "select case when k > 1 then 'big' else 'small' end as m, count(*) as c from w group by case when k > 1 then 'big' else 'small' end order by m",
      List(
        Vector(Cell.Utf8("big"), Cell.Int64(3L)),
        Vector(Cell.Utf8("small"), Cell.Int64(3L)),
      ),
      ints,
    )
  }

  "HAVING on an expression key" should "agree with DuckDB" in {
    // Finding: `having k + 1 > 2` is refused ("that SQL syntax is not supported"); DuckDB
    // returns only the key-3 group. Test-only assignment, so no engine change.
    pending
    agreePaths(
      "select k + 1 as m, count(*) as c from w group by k + 1 having k + 1 > 2 order by m",
      List(Vector(Cell.Int32(3), Cell.Int64(3L))),
      ints,
    )
  }
