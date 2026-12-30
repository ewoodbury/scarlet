package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `EXTRACT` and `date_trunc` as `GROUP BY` keys, join keys, and filters, across month, year, and
 * leap-day boundaries, with null dates, duplicate join keys, and an empty input, verified with
 * [[SqlQueryCheck.agreePaths]] against DuckDB. `date_trunc` supports only `'minute'` on a
 * timestamp (or int64 epoch), so other units stay refused by name.
 */
final class TestExtractDateTruncGrouping1054 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def micros(text: String): Long =
    LocalDateTime.parse(text).toEpochSecond(java.time.ZoneOffset.UTC) * 1000000L

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val ev: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8, 9).map(Cell.Int32.apply)),
      WideInput.nullableDates(
        "d",
        Array(
          day("2024-02-29"),
          day("2023-12-31"),
          day("2024-01-01"),
          day("2024-03-01"),
          0,
          day("2024-02-29"),
          day("2023-02-28"),
          day("2024-02-01"),
          day("2023-12-31"),
        ),
        Array(true, true, true, true, false, true, true, true, true),
      ),
      WideInput.nullableTimestamps(
        "ts",
        Array(
          micros("2024-02-29T13:45:30"),
          micros("2023-12-31T23:59:59"),
          micros("2024-01-01T00:00:10"),
          micros("2024-03-01T12:00:00"),
          0L,
          micros("2024-02-29T13:45:45"),
          micros("2023-02-28T06:30:00"),
          micros("2024-02-01T00:00:00"),
          micros("2024-01-01T00:00:10"),
        ),
        Array(true, true, true, true, false, true, true, true, true),
      ),
    ),
    3,
  )

  private val ref: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("rid", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8, 9).map(Cell.Int32.apply)),
      WideInput.nullableDates(
        "rd",
        Array(
          day("2024-02-29"),
          day("2024-01-01"),
          day("2023-12-31"),
          day("2024-03-01"),
          0,
          day("2024-02-29"),
          day("2023-02-28"),
          day("2024-02-01"),
          day("2023-12-31"),
        ),
        Array(true, true, true, true, false, true, true, true, true),
      ),
      WideInput.nullableTimestamps(
        "rts",
        Array(
          micros("2024-02-29T13:45:00"),
          micros("2024-01-01T00:00:00"),
          micros("2023-12-31T23:59:00"),
          micros("2024-03-01T12:00:00"),
          0L,
          micros("2024-02-29T13:46:00"),
          micros("2023-02-28T06:30:00"),
          micros("2024-02-01T00:00:00"),
          micros("2023-12-31T23:59:00"),
        ),
        Array(true, true, true, true, false, true, true, true, true),
      ),
    ),
    3,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.nullableDates("d", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableTimestamps("ts", Array.empty[Long], Array.empty[Boolean]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("ev" -> ev, "ref" -> ref, "empty" -> empty)

  private def i64(value: Long): Cell = Cell.Int64(value)

  private def i32(value: Int): Cell = Cell.Int32(value)

  "group by extract(year, month)" should "aggregate across year and month boundaries" in {
    agreePaths(
      "select extract(year from d) as y, extract(month from d) as m, count(*) as c, sum(id) as s " +
        "from ev group by extract(year from d), extract(month from d) " +
        "order by y nulls last, m nulls last",
      List(
        Vector(i32(2023), i32(2), i64(1), i64(7)),
        Vector(i32(2023), i32(12), i64(2), i64(11)),
        Vector(i32(2024), i32(1), i64(1), i64(3)),
        Vector(i32(2024), i32(2), i64(3), i64(15)),
        Vector(i32(2024), i32(3), i64(1), i64(4)),
        Vector(Cell.Null, Cell.Null, i64(1), i64(5)),
      ),
      tables,
    )
  }

  "group by extract(dow)" should "count weekdays, keeping the null group" in {
    agreePaths(
      "select extract(dow from d) as dow, count(*) as c from ev group by extract(dow from d) " +
        "order by dow nulls last",
      List(
        Vector(i32(0), i64(2)),
        Vector(i32(1), i64(1)),
        Vector(i32(2), i64(1)),
        Vector(i32(4), i64(3)),
        Vector(i32(5), i64(1)),
        Vector(Cell.Null, i64(1)),
      ),
      tables,
    )
  }

  "group by extract(isoyear, isodow)" should "split the new year at the ISO week boundary" in {
    agreePaths(
      "select extract(isoyear from d) as y, extract(isodow from d) as dow, count(*) as c " +
        "from ev group by extract(isoyear from d), extract(isodow from d) " +
        "order by y nulls last, dow nulls last",
      List(
        Vector(i32(2023), i32(2), i64(1)),
        Vector(i32(2023), i32(7), i64(2)),
        Vector(i32(2024), i32(1), i64(1)),
        Vector(i32(2024), i32(4), i64(3)),
        Vector(i32(2024), i32(5), i64(1)),
        Vector(Cell.Null, Cell.Null, i64(1)),
      ),
      tables,
    )
  }

  "group by extract(week)" should "count ISO weeks, leap day in week 9" in {
    agreePaths(
      "select extract(week from d) as w, count(*) as c from ev group by extract(week from d) " +
        "order by w nulls last",
      List(
        Vector(i32(1), i64(1)),
        Vector(i32(5), i64(1)),
        Vector(i32(9), i64(4)),
        Vector(i32(52), i64(2)),
        Vector(Cell.Null, i64(1)),
      ),
      tables,
    )
  }

  "group by extract(hour, minute) of a timestamp" should "count clock buckets" in {
    agreePaths(
      "select extract(hour from ts) as h, extract(minute from ts) as mi, count(*) as c " +
        "from ev group by extract(hour from ts), extract(minute from ts) " +
        "order by h nulls last, mi nulls last",
      List(
        Vector(i32(0), i32(0), i64(3)),
        Vector(i32(6), i32(30), i64(1)),
        Vector(i32(12), i32(0), i64(1)),
        Vector(i32(13), i32(45), i64(2)),
        Vector(i32(23), i32(59), i64(1)),
        Vector(Cell.Null, Cell.Null, i64(1)),
      ),
      tables,
    )
  }

  "group by date_trunc('minute', ts)" should "floor to the minute and keep the null group" in {
    agreePaths(
      "select date_trunc('minute', ts) as m, count(*) as c from ev " +
        "group by date_trunc('minute', ts) order by m nulls last",
      List(
        Vector(Cell.Timestamp(micros("2023-02-28T06:30:00")), i64(1)),
        Vector(Cell.Timestamp(micros("2023-12-31T23:59:00")), i64(1)),
        Vector(Cell.Timestamp(micros("2024-01-01T00:00:00")), i64(2)),
        Vector(Cell.Timestamp(micros("2024-02-01T00:00:00")), i64(1)),
        Vector(Cell.Timestamp(micros("2024-02-29T13:45:00")), i64(2)),
        Vector(Cell.Timestamp(micros("2024-03-01T12:00:00")), i64(1)),
        Vector(Cell.Null, i64(1)),
      ),
      tables,
    )
  }

  "group by extract(year) of a timestamp" should "split the year boundary" in {
    agreePaths(
      "select extract(year from ts) as y, count(*) as c from ev group by extract(year from ts) " +
        "order by y nulls last",
      List(
        Vector(i32(2023), i64(2)),
        Vector(i32(2024), i64(6)),
        Vector(Cell.Null, i64(1)),
      ),
      tables,
    )
  }

  "group by extract(month) with HAVING" should "keep only months with more than one row" in {
    agreePaths(
      "select extract(month from d) as m, count(*) as c from ev group by extract(month from d) " +
        "having count(*) > 1 order by m nulls last",
      List(
        Vector(i32(2), i64(4)),
        Vector(i32(12), i64(2)),
      ),
      tables,
    )
  }

  "join on extract(year, month)" should "stay refused, in SqlFrom" in {
    // DuckDB returns 16 pairs: (1,1),(1,6),(1,8),(2,3),(2,9),(3,2),(4,4),(6,1),(6,6),(6,8),
    // (7,7),(8,1),(8,6),(8,8),(9,3),(9,9). SqlFrom.splitOn refuses a two-condition equi-join.
    refused(
      "select ev.id, ref.rid from ev join ref " +
        "on extract(year from ev.d) = extract(year from ref.rd) " +
        "and extract(month from ev.d) = extract(month from ref.rd) order by ev.id, ref.rid",
      "JOIN is not supported",
      tables,
    )
  }

  "join on extract(dow)" should "stay refused, in SqlFrom" in {
    // DuckDB returns the same 16 pairs as the year/month join (weekdays align with the dates).
    // SqlFrom.equiKeys takes no EXTRACT key.
    refused(
      "select ev.id, ref.rid from ev join ref on extract(dow from ev.d) = extract(dow from ref.rd) " +
        "order by ev.id, ref.rid",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "join on date_trunc('minute')" should "stay refused, in SqlFrom" in {
    // DuckDB returns 9 pairs: (1,1),(2,3),(2,9),(3,2),(4,4),(6,1),(7,7),(8,8),(9,2).
    // SqlFrom.equiKeys takes no date_trunc key.
    refused(
      "select ev.id, ref.rid from ev join ref " +
        "on date_trunc('minute', ev.ts) = date_trunc('minute', ref.rts) order by ev.id, ref.rid",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "filter on extract(month)" should "keep February rows only" in {
    agreePaths(
      "select id, extract(day from d) as dd from ev where extract(month from d) = 2 order by id",
      List(
        Vector(i32(1), i32(29)),
        Vector(i32(6), i32(29)),
        Vector(i32(7), i32(28)),
        Vector(i32(8), i32(1)),
      ),
      tables,
    )
  }

  "filter on extract(doy)" should "keep rows past day 59, the leap-day edge" in {
    agreePaths(
      "select id, extract(doy from d) as dd from ev where extract(doy from d) > 59 order by id",
      List(
        Vector(i32(1), i32(60)),
        Vector(i32(2), i32(365)),
        Vector(i32(4), i32(61)),
        Vector(i32(6), i32(60)),
        Vector(i32(9), i32(365)),
      ),
      tables,
    )
  }

  "filter on date comparisons" should "keep the leap day and the January window" in {
    agreePaths(
      "select id from ev where d = date '2024-02-29' order by id",
      List(Vector(i32(1)), Vector(i32(6))),
      tables,
    )
    agreePaths(
      "select id, extract(month from d) as m from ev " +
        "where d >= date '2024-01-01' and d < date '2024-03-01' order by id",
      List(
        Vector(i32(1), i32(2)),
        Vector(i32(3), i32(1)),
        Vector(i32(6), i32(2)),
        Vector(i32(8), i32(2)),
      ),
      tables,
    )
  }

  "filter on extract(month) IN a list" should "keep January and February rows" in {
    agreePaths(
      "select id from ev where extract(month from d) in (1, 2) order by id",
      List(
        Vector(i32(1)),
        Vector(i32(3)),
        Vector(i32(6)),
        Vector(i32(7)),
        Vector(i32(8)),
      ),
      tables,
    )
  }

  "group by extract(year) on an empty input" should "give no rows" in {
    agreePaths(
      "select extract(year from d) as y, count(*) as c from empty group by extract(year from d) " +
        "order by y nulls last",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "date_trunc('day')" should "stay refused by name" in {
    // DuckDB truncates 2024-02-29 to 2024-02-29; Scarlet's date_trunc only takes 'minute'.
    refused("select date_trunc('day', d) as m from ev", "not supported", tables)
  }

  "date_trunc('month')" should "stay refused by name" in {
    refused("select date_trunc('month', d) as m from ev", "not supported", tables)
  }

  "date_trunc('year')" should "stay refused by name" in {
    refused("select date_trunc('year', ts) as m from ev", "not supported", tables)
  }

  "date_trunc('minute') on a date" should "stay refused by name" in {
    // DuckDB returns the date at midnight; Scarlet's minute trunc only takes Int64/Timestamp.
    refused("select date_trunc('minute', d) as m from ev", "minute of", tables)
  }
