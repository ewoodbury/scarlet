package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * Assignment 989: the consolidated binding helpers in `SqlWindow`, `SqlPosition`, and
 * `SqlCoalesce` — the shared signed-literal extraction behind `offsetOf` and `literalLong`, the
 * shared one-argument binding behind the window binders, the shared date-part binding behind
 * `bindName` / `bindDatePart` / `bindDatePartFunction`, and the shared text-or-side binding and
 * pair-widening in `SqlCoalesce`. Every query runs through [[SqlQueryCheck.agreePaths]] (optimize
 * on and off, the row path, and the DuckDB oracle).
 */
class TestWindowTextTwins989 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "lag and lead with signed offsets" should "match DuckDB" in {
    agreePaths(
      "select k, lag(v, 2) over (order by k), lead(v, -1) over (order by k) from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Null, Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(10), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Int32(30)),
      ),
      tables,
    )
  }

  "ntile and nth_value with literal bounds" should "match DuckDB" in {
    agreePaths(
      "select k, ntile(2) over (order by k), " +
        "nth_value(v, 2) over (order by k rows between unbounded preceding and current row) " +
        "from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(1L), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int64(2L), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int64(2L), Cell.Int32(20)),
      ),
      tables,
    )
  }

  "window aggregates" should "match DuckDB" in {
    agreePaths(
      "select k, sum(v) over (order by k rows between 1 preceding and current row), " +
        "count(*) over (), avg(v) over (), min(v) over (partition by k), max(lg) over () " +
        "from t order by k",
      List(
        Vector(
          Cell.Int32(1),
          Cell.Int64(10L),
          Cell.Int64(4L),
          Cell.Float64(25.0),
          Cell.Int32(10),
          Cell.Int64(400L),
        ),
        Vector(
          Cell.Int32(2),
          Cell.Int64(30L),
          Cell.Int64(4L),
          Cell.Float64(25.0),
          Cell.Int32(20),
          Cell.Int64(400L),
        ),
        Vector(
          Cell.Int32(3),
          Cell.Int64(50L),
          Cell.Int64(4L),
          Cell.Float64(25.0),
          Cell.Int32(30),
          Cell.Int64(400L),
        ),
        Vector(
          Cell.Int32(4),
          Cell.Int64(70L),
          Cell.Int64(4L),
          Cell.Float64(25.0),
          Cell.Int32(40),
          Cell.Int64(400L),
        ),
      ),
      tables,
    )
  }

  "coalesce widening an int beside a long" should "match DuckDB" in {
    agreePaths(
      "select coalesce(v, lg) from t order by k",
      List(
        Vector(Cell.Int64(10L)),
        Vector(Cell.Int64(20L)),
        Vector(Cell.Int64(30L)),
        Vector(Cell.Int64(40L)),
      ),
      tables,
    )
  }

  "coalesce widening a double beside a null" should "match DuckDB" in {
    agreePaths(
      "select coalesce(d, 1.5) from t order by k",
      List(
        Vector(Cell.Float64(1.5)),
        Vector(Cell.Float64(1.5)),
        Vector(Cell.Float64(2.5)),
        Vector(Cell.Float64(1.5)),
      ),
      tables,
    )
  }

  "nullif widening an int beside a long" should "match DuckDB" in {
    agreePaths(
      "select nullif(v, lg) from t order by k",
      List(
        Vector(Cell.Int64(10L)),
        Vector(Cell.Int64(20L)),
        Vector(Cell.Int64(30L)),
        Vector(Cell.Int64(40L)),
      ),
      tables,
    )
  }

  "date_part and the date-part names" should "match DuckDB" in {
    agreePaths(
      "select date_part('year', date '2024-03-05'), date_part('month', date '2024-03-05'), " +
        "date_part('dow', date '2024-03-05'), dayname(date '2024-03-05'), " +
        "monthname(date '2024-03-05'), hour(timestamp '2024-03-05 06:07:08') from w limit 1",
      List(
        Vector(
          Cell.Int32(2024),
          Cell.Int32(3),
          Cell.Int32(2),
          Cell.Utf8("Tuesday"),
          Cell.Utf8("March"),
          Cell.Int32(6),
        ),
      ),
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.ints("v", Array(10, 20, 30, 40)),
          WideInput.longs("lg", Array(100L, 200L, 300L, 400L)),
          WideInput.nullableDoubles(
            "d",
            Array(1.5, 0.0, 2.5, 0.0),
            Array(true, false, true, false),
          ),
        ),
        1,
      ),
      "w" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3)),
          WideInput.nullableInts(
            "d",
            Array(day("2024-03-05"), 0, day("1995-09-17")),
            Array(true, false, true),
          ),
          WideInput.nullableTimestamps(
            "ts",
            Array(micros("2024-03-05 06:07:08"), 0L, micros("1995-09-17 00:00:00")),
            Array(true, false, true),
          ),
        ),
        1,
      ),
    )

  private def day(text: String): Int =
    DateRule.parseDay(text).getOrElse(sys.error(text))

  private def micros(text: String): Long =
    DateRule.parseMicros(text).getOrElse(sys.error(text))
