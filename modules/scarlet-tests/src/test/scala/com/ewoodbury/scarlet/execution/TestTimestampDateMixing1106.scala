package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1106: timestamps compared with dates and truncated. Comparing a timestamp column with
 * a date column directly, and `date_trunc` to day, month or year, are refused (see the pins
 * below); the supported shapes compare a timestamp with a date literal or a `CAST`, truncate to a
 * minute, and group, join-filter and order on timestamps, all through [[SqlQueryCheck.agreePaths]]
 * against the DuckDB oracle. Queries whose output carries `Cell.Date` values are pinned with
 * `samePaths`, because the DuckDB oracle reads a bare `DATE` result back as an int day count while
 * Scarlet returns `Cell.Date` (the same asymmetry `TestDatesGroupBy957` pins).
 * `date_trunc('minute', ...)` as a grouping key is covered by 957; here it floors timestamps with
 * seconds.
 */
final class TestTimestampDateMixing1106 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def micros(text: String): Long =
    LocalDateTime.parse(text).toInstant(java.time.ZoneOffset.UTC).toEpochMilli * 1000L

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "events" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "d",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-01-07")),
            Cell.Date(day("2024-01-08")),
            Cell.Date(day("2024-01-07")),
            Cell.Date(day("2024-02-29")),
            Cell.Null,
            Cell.Date(day("2023-12-31")),
            Cell.Date(day("2024-01-15")),
            Cell.Date(day("2024-02-29")),
          ),
        ),
        input(
          "ts",
          ColumnKind.Timestamp,
          Vector(
            Cell.Timestamp(micros("2024-01-07T10:00:00")),
            Cell.Timestamp(micros("2024-01-08T12:30:00")),
            Cell.Timestamp(micros("2024-01-07T23:00:00")),
            Cell.Timestamp(micros("2024-02-29T08:00:00")),
            Cell.Null,
            Cell.Timestamp(micros("2023-12-31T06:00:00")),
            Cell.Timestamp(micros("2024-01-15T00:00:00")),
            Cell.Timestamp(micros("2024-02-29T18:00:00")),
          ),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Int32(30),
            Cell.Null,
            Cell.Int32(50),
            Cell.Int32(60),
            Cell.Int32(70),
            Cell.Int32(80),
          ),
        ),
      ),
      2,
    ),
    "secs" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3).map(Cell.Int32.apply)),
        input(
          "ts",
          ColumnKind.Timestamp,
          Vector(
            Cell.Timestamp(micros("2024-01-07T10:00:45")),
            Cell.Timestamp(micros("2024-01-07T10:01:15")),
            Cell.Timestamp(micros("2024-01-07T10:02:00")),
          ),
        ),
      ),
      1,
    ),
    "days" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "dd",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-01-07")),
            Cell.Date(day("2024-01-15")),
            Cell.Date(day("2024-02-29")),
          ),
        ),
        input("w", ColumnKind.Int32, Vector(Cell.Int32(100), Cell.Int32(200), Cell.Int32(300))),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.empty[Int]),
        WideInput.nullableDates("d", Array.empty[Int], Array.empty[Boolean]),
        WideInput.nullableTimestamps("ts", Array.empty[Long], Array.empty[Boolean]),
        WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      ),
      1,
    ),
  )

  private def agree(sql: String, expected: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, expected, tables)

  private def same(sql: String, expected: List[Vector[Cell]]): Unit =
    val (rows, _) = samePaths(sql, tables)
    rows shouldBe expected

  "a timestamp" should "compare with a date literal" in {
    agree(
      "select k from events where ts >= date '2024-01-08' order by k",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(7)),
        Vector(Cell.Int32(8)),
      ),
    )
  }

  "a date" should "compare with a date literal" in {
    agree(
      "select k from events where d > date '2024-01-07' order by k",
      List(
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(7)),
        Vector(Cell.Int32(8)),
      ),
    )
  }

  "cast(ts as date)" should "compare with the date column" in {
    agree(
      "select k from events where cast(ts as date) = d order by k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(6)),
        Vector(Cell.Int32(7)),
        Vector(Cell.Int32(8)),
      ),
    )
    agree("select k from events where cast(ts as date) > d order by k", List.empty)
  }

  "cast(d as timestamp)" should "compare with the timestamp column" in {
    agree(
      "select k, cast(d as timestamp) as t from events order by k",
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(micros("2024-01-07T00:00:00"))),
        Vector(Cell.Int32(2), Cell.Timestamp(micros("2024-01-08T00:00:00"))),
        Vector(Cell.Int32(3), Cell.Timestamp(micros("2024-01-07T00:00:00"))),
        Vector(Cell.Int32(4), Cell.Timestamp(micros("2024-02-29T00:00:00"))),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Timestamp(micros("2023-12-31T00:00:00"))),
        Vector(Cell.Int32(7), Cell.Timestamp(micros("2024-01-15T00:00:00"))),
        Vector(Cell.Int32(8), Cell.Timestamp(micros("2024-02-29T00:00:00"))),
      ),
    )
    agree(
      "select k from events where ts >= cast(d as timestamp) order by k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(6)),
        Vector(Cell.Int32(7)),
        Vector(Cell.Int32(8)),
      ),
    )
  }

  "cast(ts as date)" should "project the calendar date, keeping NULLs" in {
    same(
      "select k, cast(ts as date) as dd from events order by k",
      List(
        Vector(Cell.Int32(1), Cell.Date(day("2024-01-07"))),
        Vector(Cell.Int32(2), Cell.Date(day("2024-01-08"))),
        Vector(Cell.Int32(3), Cell.Date(day("2024-01-07"))),
        Vector(Cell.Int32(4), Cell.Date(day("2024-02-29"))),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Date(day("2023-12-31"))),
        Vector(Cell.Int32(7), Cell.Date(day("2024-01-15"))),
        Vector(Cell.Int32(8), Cell.Date(day("2024-02-29"))),
      ),
    )
  }

  "date_trunc('minute', ts)" should "floor timestamps with seconds" in {
    agree(
      "select k, date_trunc('minute', ts) as t from secs order by k",
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(micros("2024-01-07T10:00:00"))),
        Vector(Cell.Int32(2), Cell.Timestamp(micros("2024-01-07T10:01:00"))),
        Vector(Cell.Int32(3), Cell.Timestamp(micros("2024-01-07T10:02:00"))),
      ),
    )
  }

  "timestamps" should "group by themselves, NULL in one group" in {
    agree(
      "select ts, count(*) from events group by ts order by ts",
      List(
        Vector(Cell.Timestamp(micros("2023-12-31T06:00:00")), Cell.Int64(1)),
        Vector(Cell.Timestamp(micros("2024-01-07T10:00:00")), Cell.Int64(1)),
        Vector(Cell.Timestamp(micros("2024-01-07T23:00:00")), Cell.Int64(1)),
        Vector(Cell.Timestamp(micros("2024-01-08T12:30:00")), Cell.Int64(1)),
        Vector(Cell.Timestamp(micros("2024-01-15T00:00:00")), Cell.Int64(1)),
        Vector(Cell.Timestamp(micros("2024-02-29T08:00:00")), Cell.Int64(1)),
        Vector(Cell.Timestamp(micros("2024-02-29T18:00:00")), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
    )
  }

  "dates" should "group with sums, NULL in one group" in {
    same(
      "select d, sum(v) from events group by d order by d",
      List(
        Vector(Cell.Date(day("2023-12-31")), Cell.Int64(60)),
        Vector(Cell.Date(day("2024-01-07")), Cell.Int64(40)),
        Vector(Cell.Date(day("2024-01-08")), Cell.Int64(20)),
        Vector(Cell.Date(day("2024-01-15")), Cell.Int64(70)),
        Vector(Cell.Date(day("2024-02-29")), Cell.Int64(80)),
        Vector(Cell.Null, Cell.Int64(50)),
      ),
    )
  }

  "timestamps" should "order ascending and descending, NULLs last" in {
    agree(
      "select k, ts from events order by ts",
      List(
        Vector(Cell.Int32(6), Cell.Timestamp(micros("2023-12-31T06:00:00"))),
        Vector(Cell.Int32(1), Cell.Timestamp(micros("2024-01-07T10:00:00"))),
        Vector(Cell.Int32(3), Cell.Timestamp(micros("2024-01-07T23:00:00"))),
        Vector(Cell.Int32(2), Cell.Timestamp(micros("2024-01-08T12:30:00"))),
        Vector(Cell.Int32(7), Cell.Timestamp(micros("2024-01-15T00:00:00"))),
        Vector(Cell.Int32(4), Cell.Timestamp(micros("2024-02-29T08:00:00"))),
        Vector(Cell.Int32(8), Cell.Timestamp(micros("2024-02-29T18:00:00"))),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
    agree(
      "select k, ts from events order by ts desc",
      List(
        Vector(Cell.Int32(8), Cell.Timestamp(micros("2024-02-29T18:00:00"))),
        Vector(Cell.Int32(4), Cell.Timestamp(micros("2024-02-29T08:00:00"))),
        Vector(Cell.Int32(7), Cell.Timestamp(micros("2024-01-15T00:00:00"))),
        Vector(Cell.Int32(2), Cell.Timestamp(micros("2024-01-08T12:30:00"))),
        Vector(Cell.Int32(3), Cell.Timestamp(micros("2024-01-07T23:00:00"))),
        Vector(Cell.Int32(1), Cell.Timestamp(micros("2024-01-07T10:00:00"))),
        Vector(Cell.Int32(6), Cell.Timestamp(micros("2023-12-31T06:00:00"))),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
  }

  "counts" should "skip NULL timestamps and dates" in {
    agree(
      "select count(ts), count(d), count(*) from events",
      List(Vector(Cell.Int64(7), Cell.Int64(7), Cell.Int64(8))),
    )
  }

  "min and max" should "keep timestamp and date cells" in {
    same(
      "select min(ts), max(ts), min(d), max(d) from events",
      List(
        Vector(
          Cell.Timestamp(micros("2023-12-31T06:00:00")),
          Cell.Timestamp(micros("2024-02-29T18:00:00")),
          Cell.Date(day("2023-12-31")),
          Cell.Date(day("2024-02-29")),
        ),
      ),
    )
  }

  "an empty input" should "publish nothing for timestamps" in {
    agree("select k, ts from empty order by ts", List.empty)
    agree("select ts, count(*) from empty group by ts order by ts", List.empty)
  }

  "a timestamp compared with a date column" should "be refused by name" in {
    // DuckDB treats the date as midnight: ts > d returns k = 1, 2, 3, 4, 6, 8;
    // ts <= d returns k = 7; ts = d returns k = 7; ts < d returns no rows.
    refusedAtCollect(
      "select k, ts, d from events where ts > d order by k",
      "does not apply",
      tables,
    )
    refusedAtCollect("select k from events where ts <= d order by k", "does not apply", tables)
    refusedAtCollect("select k from events where ts = d order by k", "does not apply", tables)
    refusedAtCollect("select k from events where ts < d order by k", "does not apply", tables)
  }

  "date_trunc to day, month or year" should "be refused by name" in {
    // DuckDB floors to midnight / the first of the month / the first of the year.
    refusedAtCollect(
      "select k, date_trunc('day', ts) as t from events order by k",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select date_trunc('month', ts) as t, count(*) from events group by t order by t",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, date_trunc('year', ts) as t from events order by k",
      "a string is not supported",
      tables,
    )
  }

  "a cast in a grouping key or a join condition" should "be refused by name" in {
    // DuckDB groups by the calendar date and joins (1, 100), (3, 100), (4, 300),
    // (7, 200), (8, 300).
    refusedAtCollect(
      "select cast(ts as date) as dd, count(*) from events group by dd order by dd",
      "CAST is not supported",
      tables,
    )
    refusedAtCollect(
      "select e.k, days.w from events e join days on cast(e.ts as date) = days.dd order by e.k",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "date and timestamp arithmetic" should "be refused by name" in {
    // DuckDB adds the day to the date and returns timestamps; ts - d returns no rows.
    refusedAtCollect(
      "select k, d + interval 1 day from events order by k",
      "an interval is not supported",
      tables,
    )
    refusedAtCollect(
      "select k from events where ts - d > interval 1 day order by k",
      "does not apply",
      tables,
    )
  }
