package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Date and timestamp arithmetic against the DuckDB oracle through [[SqlQueryCheck.duckPaths]]:
 * literal dates and timestamps shifted by day, month, year, hour, minute, and second intervals,
 * including month-end clamping and leap days. Date results are read back through `extract` parts,
 * since DuckDB reads a bare `DATE` result as an int day count and `duckPaths` compares `Cell.Date`
 * values exactly. Arithmetic on date and timestamp *columns* (`d + 1`, `d - e`,
 * `t + interval ...`) still needs a `ColumnExpr` kernel, so those stay pinned as refusals here
 * rather than being silently wrong.
 */
final class TestDateArithmeticDifferential890 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def micros(text: String): Long =
    LocalDateTime.parse(text).toInstant(java.time.ZoneOffset.UTC).toEpochMilli * 1000L

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4)),
          ),
          input(
            "d",
            ColumnKind.Date,
            Vector(
              Cell.Date(day("2024-02-29")),
              Cell.Date(day("2024-01-31")),
              Cell.Null,
              Cell.Date(day("2023-12-31")),
            ),
          ),
          input(
            "e",
            ColumnKind.Date,
            Vector(
              Cell.Date(day("2024-02-01")),
              Cell.Date(day("2024-02-29")),
              Cell.Date(day("2023-12-31")),
              Cell.Null,
            ),
          ),
          input(
            "t",
            ColumnKind.Timestamp,
            Vector(
              Cell.Timestamp(micros("2024-02-29T10:30:00")),
              Cell.Timestamp(micros("2024-01-31T23:59:59")),
              Cell.Null,
              Cell.Timestamp(micros("2023-12-31T00:00:00")),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables, dates = Set("d", "e"))
    val _ = scarlet

  private def parts(sql: String): Unit =
    agree(
      s"select k, extract(year from $sql) as y, extract(month from $sql) as m, " +
        s"extract(day from $sql) as d from w order by k",
    )

  private def stampParts(sql: String): Unit =
    agree(
      s"select k, extract(year from $sql) as y, extract(month from $sql) as m, " +
        s"extract(day from $sql) as d, extract(hour from $sql) as h, extract(minute from $sql) as mi, " +
        s"extract(second from $sql) as s from w order by k",
    )

  "a date plus a day interval" should "add days, matching DuckDB" in {
    parts("date '2024-02-29' + interval 2 day")
    parts("date '2024-02-29' - interval '28' day")
  }

  it should "shift months, clamping to the target month's last day" in {
    parts("date '2024-01-31' + interval 1 month")
    parts("date '2024-03-31' - interval 1 month")
    parts("date '2024-02-29' + interval 1 year")
  }

  it should "shift a timestamp by a month, keeping its time of day" in {
    stampParts("timestamp '2024-01-31T23:59:59' + interval 1 month")
    stampParts("timestamp '2024-03-31T12:00:00' - interval 1 month")
  }

  it should "shift dates and timestamps by hours, minutes, and seconds" in {
    stampParts("date '2024-02-29' + interval '1 hour'")
    stampParts("timestamp '2024-02-29T10:30:00' + interval '90 minutes'")
    stampParts("timestamp '2024-02-29T10:30:00' - interval '1 hour'")
    stampParts("timestamp '2024-02-29T10:30:00' + interval 1 day")
  }

  it should "shift a date literal in a comparison against a date column" in {
    agree(
      "select k from w where d > date '2024-02-28' + interval '1' day order by k",
    )
    agree(
      "select k from w where t > timestamp '2024-02-29T10:00:00' + interval '1 hour' order by k",
    )
  }

  it should "still refuse column arithmetic, which needs a ColumnExpr kernel" in {
    refused("select k, d + 1 from w", "does not apply", tables)
    refused("select k, d - e from w", "does not apply", tables)
    refused("select k, t + interval '1 hour' from w", "an interval", tables)
  }
