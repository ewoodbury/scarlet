package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * A date literal plus a day interval, matching DuckDB. Scarlet keeps the date as an int32 day
 * count, so the tests compare calendar dates with `extract(year ...)`, `extract(month ...)`, and
 * `extract(day ...)` on both paths. DuckDB returns a timestamp for the sum; the calendar parts
 * agree. Quoted counts, the plural `days`, and a zero count work; a zero month count keeps the
 * date, and nonzero month and week intervals keep today's refusals.
 */
class TestDatePlusDayInterval813 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "date plus a day interval" should "add days, matching DuckDB" in {
    val sql =
      """select k, extract(year from date '2024-03-05' + interval 2 day) as y,
        |extract(month from date '2024-03-05' + interval 2 day) as m,
        |extract(day from date '2024-03-05' + interval 2 day) as d from w order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(7)),
      Vector(Cell.Int32(2), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(7)),
      Vector(Cell.Int32(3), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(7)),
    )
    agreePaths(sql, expected, tables) should include("WideCompute")
  }

  "date plus a quoted day interval and the plural days" should "match DuckDB" in {
    val sql =
      """select k, extract(day from date '2024-03-05' + interval '2' day) as quoted,
        |extract(day from date '2024-03-05' + interval 2 days) as plural from w order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(7), Cell.Int32(7)),
      Vector(Cell.Int32(2), Cell.Int32(7), Cell.Int32(7)),
      Vector(Cell.Int32(3), Cell.Int32(7), Cell.Int32(7)),
    )
    agreePaths(sql, expected, tables) should include("WideCompute")
  }

  "date plus zero days" should "keep the date, matching DuckDB" in {
    val sql =
      """select k, extract(year from date '2024-03-05' + interval 0 day) as y,
        |extract(day from date '2024-03-05' + interval 0 day) as d from w order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(5)),
      Vector(Cell.Int32(2), Cell.Int32(2024), Cell.Int32(5)),
      Vector(Cell.Int32(3), Cell.Int32(2024), Cell.Int32(5)),
    )
    agreePaths(sql, expected, tables) should include("WideCompute")
  }

  "date plus a day interval in a WHERE" should "keep every row, matching DuckDB" in {
    val sql =
      "select k from w where date '2024-03-05' + interval 2 day > date '2024-03-06' order by k"
    val (columnar, _) = duckPaths(sql, tables)
    columnar shouldBe List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
  }

  "date minus a day interval" should "still subtract, matching DuckDB" in {
    val sql =
      """select k, extract(year from date '2024-03-05' - interval 2 day) as y,
        |extract(month from date '2024-03-05' - interval 2 day) as m,
        |extract(day from date '2024-03-05' - interval 2 day) as d from w order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(3)),
      Vector(Cell.Int32(2), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(3)),
      Vector(Cell.Int32(3), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(3)),
    )
    agreePaths(sql, expected, tables) should include("WideCompute")
  }

  "zero months" should "keep the date, matching DuckDB" in {
    val sql =
      """select k, extract(year from date '2024-03-05' + interval 0 month) as y,
        |extract(month from date '2024-03-05' + interval 0 month) as m,
        |extract(day from date '2024-03-05' + interval 0 month) as d from w order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(5)),
      Vector(Cell.Int32(2), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(5)),
      Vector(Cell.Int32(3), Cell.Int32(2024), Cell.Int32(3), Cell.Int32(5)),
    )
    agreePaths(sql, expected, tables) should include("WideCompute")
  }

  "a week interval" should "stay refused" in {
    refused(
      "select date '2024-03-05' + interval 1 week from w",
      "that interval is not supported",
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1, 2, 3))), 1),
    )
