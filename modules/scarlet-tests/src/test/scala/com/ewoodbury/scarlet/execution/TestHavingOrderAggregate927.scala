package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * `HAVING` without `GROUP BY` and `ORDER BY` on aggregates, verified with
 * [[SqlQueryCheck.agreePaths]] (all paths plus the DuckDB oracle, with exact expected cells),
 * including empty input. Test only; refusals are recorded as `pending` findings, not engine
 * changes.
 */
final class TestHavingOrderAggregate927 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val ints: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 1, 2, 3)),
          WideInput.ints("v", Array(10, 20, 30, 40, 50)),
        ),
        2,
      ),
    )

  private val empty: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("k", Array.empty), WideInput.ints("v", Array.empty)),
        1,
      ),
    )

  "ORDER BY an aggregate alias" should "agree with DuckDB" in {
    val expected = List(
      Vector(Cell.Int32(2), Cell.Int64(60L)),
      Vector(Cell.Int32(3), Cell.Int64(50L)),
      Vector(Cell.Int32(1), Cell.Int64(40L)),
    )
    agreePaths("select k, sum(v) as s from w group by k order by s desc", expected, ints)
  }

  "grouped HAVING on an aggregate" should "agree with DuckDB" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int64(2L)),
    )
    agreePaths(
      "select k, count(*) as c from w group by k having count(*) > 1 order by k",
      expected,
      ints,
    )
  }

  "a grouped query over empty input" should "agree with DuckDB" in {
    agreePaths("select k, count(*) as c from w group by k order by k", List.empty, empty)
  }

  "HAVING without GROUP BY, true" should "agree with DuckDB" in {
    // Finding: `having count(*) > 1` without GROUP BY is refused ("that SQL syntax is not
    // supported"); DuckDB returns the single aggregate row. Test-only, so no engine change.
    pending
    agreePaths(
      "select count(*) as c from w having count(*) > 1",
      List(Vector(Cell.Int64(5L))),
      ints,
    )
  }

  "HAVING without GROUP BY, false" should "agree with DuckDB" in {
    // Finding: same refusal; DuckDB returns no rows for `having count(*) > 10`.
    pending
    agreePaths("select count(*) as c from w having count(*) > 10", List.empty, ints)
  }

  "HAVING without GROUP BY over empty input" should "agree with DuckDB" in {
    // Finding: same refusal; DuckDB returns no rows over empty input.
    pending
    agreePaths(
      "select count(*) as c from w having count(*) > 1",
      List.empty,
      empty,
    )
  }

  "ORDER BY an aggregate not in the select list" should "agree with DuckDB" in {
    // Finding: `order by sum(v)` with only `k` selected is refused ("a grouped select
    // lists the keys, then count, sum, min, max, and count(distinct)"); DuckDB orders by
    // the aggregate. Test-only, so no engine change.
    pending
    agreePaths(
      "select k from w group by k order by sum(v) desc",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(1)),
      ),
      ints,
    )
  }

  "ORDER BY count(*) not in the select list" should "agree with DuckDB" in {
    // Finding: same refusal as above; DuckDB orders the count-2 groups before the count-1
    // group.
    pending
    agreePaths(
      "select k from w group by k order by count(*) desc",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
      ),
      ints,
    )
  }
