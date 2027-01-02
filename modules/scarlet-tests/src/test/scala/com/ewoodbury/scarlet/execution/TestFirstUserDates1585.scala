package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime, ZoneOffset}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1585, date group: a date or timestamp column plus or minus a literal interval, and
 * `date_trunc` to a day, week, month, quarter, or year. Nulls stay null. An empty table yields no
 * rows. Answers are DuckDB's, on the optimize, plain, and row paths.
 */
final class TestFirstUserDates1585 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def micros(text: String): Long =
    LocalDateTime.parse(text).toInstant(ZoneOffset.UTC).toEpochMilli * 1000L

  private def column(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val rows: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      column("k", ColumnKind.Int32, Vector(1, 2, 3, 4).map(Cell.Int32.apply)),
      column(
        "d",
        ColumnKind.Date,
        Vector(
          Cell.Date(day("2024-01-31")),
          Cell.Date(day("2024-02-29")),
          Cell.Null,
          Cell.Date(day("2023-12-31")),
        ),
      ),
      column(
        "ts",
        ColumnKind.Timestamp,
        Vector(
          Cell.Timestamp(micros("2024-01-31T23:59:59")),
          Cell.Timestamp(micros("2024-02-29T00:00:00")),
          Cell.Null,
          Cell.Timestamp(micros("2023-12-31T00:00:01")),
        ),
      ),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      column("k", ColumnKind.Int32, Vector.empty[Cell]),
      column("d", ColumnKind.Date, Vector.empty[Cell]),
      column("ts", ColumnKind.Timestamp, Vector.empty[Cell]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> rows, "empty" -> empty)

  "a date column plus or minus an interval" should "agree with DuckDB, including nulls" in {
    Vector(
      "select k, d + interval 1 day from t order by k",
      "select k, d - interval 1 day from t order by k",
      "select k, interval 1 month + d from t order by k",
      "select k, d + interval 1 month from t order by k",
      "select k, d - interval 1 month from t order by k",
      "select k, d + interval 1 year from t order by k",
      "select k, d + interval 1 hour from t order by k",
      "select k, d - interval 30 minute from t order by k",
      "select k, d + interval 90 second from t order by k",
    ).foreach(sql => withClue(sql)(duckPaths(sql, tables)))
  }

  "a timestamp column plus or minus an interval" should "agree with DuckDB, including nulls" in {
    Vector(
      "select k, ts + interval 1 day from t order by k",
      "select k, ts - interval 2 day from t order by k",
      "select k, ts + interval 1 month from t order by k",
      "select k, ts - interval 1 year from t order by k",
      "select k, ts + interval 1 hour from t order by k",
      "select k, ts - interval 90 second from t order by k",
      "select k, ts + interval '30' minute from t order by k",
    ).foreach(sql => withClue(sql)(duckPaths(sql, tables)))
  }

  "date_trunc" should "agree with DuckDB for day, week, month, quarter, and year" in {
    Vector(
      "select k, date_trunc('day', d) from t order by k",
      "select k, date_trunc('week', d) from t order by k",
      "select k, date_trunc('month', d) from t order by k",
      "select k, date_trunc('quarter', d) from t order by k",
      "select k, date_trunc('year', d) from t order by k",
      "select k, date_trunc('day', ts) from t order by k",
      "select k, date_trunc('week', ts) from t order by k",
      "select k, date_trunc('month', ts) from t order by k",
      "select k, date_trunc('quarter', ts) from t order by k",
      "select k, date_trunc('year', ts) from t order by k",
      "select date_trunc('month', d) as m, count(*) as c from t " +
        "group by date_trunc('month', d) order by m",
      "select d + interval 1 month as m, count(*) as c from t " +
        "group by d + interval 1 month order by m",
    ).foreach(sql => withClue(sql)(duckPaths(sql, tables)))
  }

  "an empty table" should "yield no rows" in {
    Vector(
      "select k, d + interval 1 month from empty order by k",
      "select k, ts - interval 1 day from empty order by k",
      "select k, date_trunc('week', d) from empty order by k",
      "select date_trunc('year', ts) as y, count(*) as c from empty " +
        "group by date_trunc('year', ts) order by y",
    ).foreach(sql => withClue(sql)(duckPaths(sql, tables)))
  }

  "an unknown unit" should "stay refused" in {
    refused(
      "select k, date_trunc('hour', ts) from t order by k",
      "a string is not supported",
      tables,
    )
    refused(
      "select k, d + interval 1 week from t order by k",
      "that interval is not supported",
      tables,
    )
  }
