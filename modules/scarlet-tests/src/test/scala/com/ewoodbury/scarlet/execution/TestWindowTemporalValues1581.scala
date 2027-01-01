package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1581. `first_value`, `last_value`, and `lag`/`lead` with a default copy a DATE,
 * TIMESTAMP, or TIME, including a null source row and the row that uses the default. Each query
 * matches DuckDB.
 */
final class TestWindowTemporalValues1581 extends AnyFlatSpec with SqlQueryCheck:

  private val ids = Array(1, 2, 3)
  private val present = Array(true, false, true)

  private def table(value: WideInput): Map[String, Dataset[Row]] =
    Map("t" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", ids), value), 1))

  private val frame =
    "over (order by id rows between unbounded preceding and unbounded following)"

  "date windows" should "match DuckDB" in {
    val sql =
      s"""select id,
         |  first_value(d) $frame as first,
         |  last_value(d) $frame as last,
         |  lag(d, 1, DATE '1999-12-31') over (order by id) as prev,
         |  lead(d, 1, DATE '2099-01-01') over (order by id) as next
         |from t
         |order by id""".stripMargin
    val _ = duckPaths(
      sql,
      table(WideInput.nullableDates("d", Array(19723, 0, 19725), present)),
    )
  }

  "timestamp windows" should "match DuckDB" in {
    val day = 86400_000_000L
    val sql =
      s"""select id,
         |  first_value(ts) $frame as first,
         |  last_value(ts) $frame as last,
         |  lag(ts, 1, TIMESTAMP '1999-12-31 00:00:00') over (order by id) as prev,
         |  lead(ts, 1, TIMESTAMP '2099-01-01 00:00:00') over (order by id) as next
         |from t
         |order by id""".stripMargin
    val _ = duckPaths(
      sql,
      table(WideInput.nullableTimestamps("ts", Array(19723L * day, 0L, 19725L * day), present)),
    )
  }

  "time windows" should "match DuckDB" in {
    val sql =
      s"""select id,
         |  first_value(t) $frame as first,
         |  last_value(t) $frame as last,
         |  lag(t, 1, TIME '01:02:03') over (order by id) as prev,
         |  lead(t, 1, TIME '23:00:00') over (order by id) as next
         |from t
         |order by id""".stripMargin
    val _ = duckPaths(
      sql,
      table(WideInput.nullableTimes("t", Array(0L, 0L, 43_200_000_000L), present)),
    )
  }
