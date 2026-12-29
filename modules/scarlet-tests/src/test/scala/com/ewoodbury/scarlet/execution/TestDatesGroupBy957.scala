package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Date and timestamp expressions under `GROUP BY`, verified with [[SqlQueryCheck.agreePaths]]
 * (optimize on/off, row path, DuckDB oracle) wherever the output cells are integers or timestamps.
 * `min`/`max` of a `Date` key is pinned with `samePaths`, since the DuckDB oracle reads a bare
 * `DATE` result back as an int day count while Scarlet returns `Cell.Date`.
 *
 * `date_trunc` only floors to a minute of a timestamp; other units, date-plus-interval, and
 * date-minus-date stay refused, and the refusals are pinned below with DuckDB's expected answers
 * recorded in the assignment's `## Results`.
 */
final class TestDatesGroupBy957 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def micros(text: String): Long =
    LocalDateTime.parse(text).toInstant(java.time.ZoneOffset.UTC).toEpochMilli * 1000L

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val events: Dataset[Row] = DatasetPlans.ofColumns(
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
        "e",
        ColumnKind.Date,
        Vector(
          Cell.Date(day("2024-01-01")),
          Cell.Date(day("2024-01-05")),
          Cell.Null,
          Cell.Date(day("2024-02-01")),
          Cell.Date(day("2024-01-01")),
          Cell.Null,
          Cell.Date(day("2024-01-15")),
          Cell.Date(day("2023-12-31")),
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
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array.empty[Int]),
      WideInput.nullableDates("d", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableDates("e", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableTimestamps("ts", Array.empty[Long], Array.empty[Boolean]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("events" -> events, "empty" -> empty)

  "EXTRACT(year) as a grouping key" should "agree with DuckDB, nulls in one group" in {
    agreePaths(
      "select extract(year from d) as y, count(*) as c, sum(v) as s from events " +
        "group by extract(year from d) order by y",
      List(
        Vector(Cell.Int32(2023), Cell.Int64(1L), Cell.Int64(60L)),
        Vector(Cell.Int32(2024), Cell.Int64(6L), Cell.Int64(210L)),
        Vector(Cell.Null, Cell.Int64(1L), Cell.Int64(50L)),
      ),
      tables,
    )
  }

  "EXTRACT(month) as a grouping key" should "agree with DuckDB, nulls in one group" in {
    agreePaths(
      "select extract(month from d) as m, count(*) as c from events " +
        "group by extract(month from d) order by m",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(12), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "EXTRACT(dow) as a grouping key" should "agree with DuckDB" in {
    agreePaths(
      "select extract(dow from d) as w, count(*) as c from events " +
        "group by extract(dow from d) order by w",
      List(
        Vector(Cell.Int32(0), Cell.Int64(3L)),
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(4), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "EXTRACT(doy) as a grouping key" should "agree with DuckDB" in {
    agreePaths(
      "select extract(doy from d) as n, count(*) as c from events " +
        "group by extract(doy from d) order by n",
      List(
        Vector(Cell.Int32(7), Cell.Int64(2L)),
        Vector(Cell.Int32(8), Cell.Int64(1L)),
        Vector(Cell.Int32(15), Cell.Int64(1L)),
        Vector(Cell.Int32(60), Cell.Int64(2L)),
        Vector(Cell.Int32(365), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "EXTRACT(quarter) as a grouping key" should "agree with DuckDB" in {
    agreePaths(
      "select extract(quarter from d) as q, count(*) as c from events " +
        "group by extract(quarter from d) order by q",
      List(
        Vector(Cell.Int32(1), Cell.Int64(6L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "EXTRACT(year) of a timestamp as a grouping key" should "agree with DuckDB" in {
    agreePaths(
      "select extract(year from ts) as y, count(*) as c from events " +
        "group by extract(year from ts) order by y",
      List(
        Vector(Cell.Int32(2023), Cell.Int64(1L)),
        Vector(Cell.Int32(2024), Cell.Int64(6L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "EXTRACT(year) of two date columns as grouping keys" should "agree with DuckDB" in {
    agreePaths(
      "select extract(year from d) as y, extract(year from e) as ey, count(*) as c from events " +
        "group by extract(year from d), extract(year from e) order by y, ey",
      List(
        Vector(Cell.Int32(2023), Cell.Null, Cell.Int64(1L)),
        Vector(Cell.Int32(2024), Cell.Int32(2023), Cell.Int64(1L)),
        Vector(Cell.Int32(2024), Cell.Int32(2024), Cell.Int64(4L)),
        Vector(Cell.Int32(2024), Cell.Null, Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int32(2024), Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "min and max of a date by EXTRACT(month)" should "keep the date cells and null group" in {
    samePaths(
      "select extract(month from d) as m, min(d) as mn, max(d) as mx from events " +
        "group by extract(month from d) order by m",
      tables,
    )._1 shouldBe List(
      Vector(Cell.Int32(1), Cell.Date(19729), Cell.Date(19737)),
      Vector(Cell.Int32(2), Cell.Date(19782), Cell.Date(19782)),
      Vector(Cell.Int32(12), Cell.Date(19722), Cell.Date(19722)),
      Vector(Cell.Null, Cell.Null, Cell.Null),
    )
  }

  "min and max of a timestamp by EXTRACT(month)" should "agree with DuckDB" in {
    agreePaths(
      "select extract(month from ts) as m, min(ts) as mn, max(ts) as mx from events " +
        "group by extract(month from ts) order by m",
      List(
        Vector(
          Cell.Int32(1),
          Cell.Timestamp(1704621600000000L),
          Cell.Timestamp(1705276800000000L),
        ),
        Vector(
          Cell.Int32(2),
          Cell.Timestamp(1709193600000000L),
          Cell.Timestamp(1709229600000000L),
        ),
        Vector(
          Cell.Int32(12),
          Cell.Timestamp(1704002400000000L),
          Cell.Timestamp(1704002400000000L),
        ),
        Vector(Cell.Null, Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "EXTRACT inside an aggregate" should "agree with DuckDB" in {
    agreePaths(
      "select k, min(extract(month from d)) as m from events group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int32(12)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
      ),
      tables,
    )
  }

  "HAVING on the aggregate count of a dow group" should "agree with DuckDB" in {
    agreePaths(
      "select extract(dow from d) as w, count(*) as c from events " +
        "group by extract(dow from d) having count(*) >= 2 order by w",
      List(
        Vector(Cell.Int32(0), Cell.Int64(3L)),
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(4), Cell.Int64(2L)),
      ),
      tables,
    )
  }

  "HAVING on a max timestamp comparison" should "agree with DuckDB" in {
    agreePaths(
      "select extract(month from ts) as m, count(*) as c from events " +
        "group by extract(month from ts) having max(ts) > cast('2024-01-08' as timestamp) order by m",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
      ),
      tables,
    )
  }

  "HAVING on a min timestamp comparison" should "agree with DuckDB" in {
    agreePaths(
      "select extract(month from ts) as m, count(*) as c from events " +
        "group by extract(month from ts) having min(ts) >= cast('2024-01-08' as timestamp) order by m",
      List(
        Vector(Cell.Int32(2), Cell.Int64(2L)),
      ),
      tables,
    )
  }

  "date_trunc('minute', ts) as a grouping key" should "agree with DuckDB" in {
    agreePaths(
      "select date_trunc('minute', ts) as m, count(*) as c from events " +
        "group by date_trunc('minute', ts) order by m",
      List(
        Vector(Cell.Timestamp(1704002400000000L), Cell.Int64(1L)),
        Vector(Cell.Timestamp(1704621600000000L), Cell.Int64(1L)),
        Vector(Cell.Timestamp(1704668400000000L), Cell.Int64(1L)),
        Vector(Cell.Timestamp(1704717000000000L), Cell.Int64(1L)),
        Vector(Cell.Timestamp(1705276800000000L), Cell.Int64(1L)),
        Vector(Cell.Timestamp(1709193600000000L), Cell.Int64(1L)),
        Vector(Cell.Timestamp(1709229600000000L), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "date_trunc('minute', ts) beside a key" should "agree with DuckDB" in {
    agreePaths(
      "select k, date_trunc('minute', ts) as m from events order by k",
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(1704621600000000L)),
        Vector(Cell.Int32(2), Cell.Timestamp(1704717000000000L)),
        Vector(Cell.Int32(3), Cell.Timestamp(1704668400000000L)),
        Vector(Cell.Int32(4), Cell.Timestamp(1709193600000000L)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Timestamp(1704002400000000L)),
        Vector(Cell.Int32(7), Cell.Timestamp(1705276800000000L)),
        Vector(Cell.Int32(8), Cell.Timestamp(1709229600000000L)),
      ),
      tables,
    )
  }

  "ORDER BY on a derived day-of-year" should "keep the date cells and nulls last" in {
    samePaths("select d, extract(doy from d) as n from events order by n", tables)._1 shouldBe
      List(
        Vector(Cell.Date(19729), Cell.Int32(7)),
        Vector(Cell.Date(19729), Cell.Int32(7)),
        Vector(Cell.Date(19730), Cell.Int32(8)),
        Vector(Cell.Date(19737), Cell.Int32(15)),
        Vector(Cell.Date(19782), Cell.Int32(60)),
        Vector(Cell.Date(19782), Cell.Int32(60)),
        Vector(Cell.Date(19722), Cell.Int32(365)),
        Vector(Cell.Null, Cell.Null),
      )
  }

  "an empty input" should "give no groups for extract or date_trunc keys" in {
    agreePaths(
      "select extract(year from d) as y, count(*) as c from empty " +
        "group by extract(year from d) order by y",
      List.empty[Vector[Cell]],
      tables,
    )
    agreePaths(
      "select date_trunc('minute', ts) as m, count(*) as c from empty " +
        "group by date_trunc('minute', ts) order by m",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "date_trunc units other than minute" should "stay refused" in {
    refused(
      "select date_trunc('month', d) as m, count(*) as c from events " +
        "group by date_trunc('month', d) order by m",
      "is not supported",
      tables,
    )
    refused(
      "select date_trunc('day', ts) as m, count(*) as c from events " +
        "group by date_trunc('day', ts) order by m",
      "is not supported",
      tables,
    )
    refused(
      "select date_trunc('year', d) as y, count(*) as c from events " +
        "group by date_trunc('year', d) order by y",
      "is not supported",
      tables,
    )
  }

  "a date or timestamp plus an interval" should "stay refused, even inside aggregates" in {
    refused(
      "select k, d + interval 7 day as shifted from events order by k",
      "an interval is not supported",
      tables,
    )
    refused(
      "select k, ts + interval 1 hour as shifted from events order by k",
      "an interval is not supported",
      tables,
    )
    refused(
      "select sum(d + interval 7 day) as s from events",
      "an interval is not supported",
      tables,
    )
  }

  "a date difference" should "stay refused, even inside aggregates" in {
    refused("select k, d - e as gap from events order by k", "does not apply", tables)
    refused("select sum(d - e) as total from events", "does not apply", tables)
    refused("select max(d - e) as mx from events", "does not apply", tables)
    refused(
      "select k, min(d - e) as gap from events group by k order by k",
      "does not apply",
      tables,
    )
  }

  "HAVING on an EXTRACT of the key" should "stay refused" in {
    refused(
      "select extract(month from d) as m, count(*) as c from events " +
        "group by extract(month from d) having extract(month from d) > 1 order by m",
      "that SQL syntax is not supported",
      tables,
    )
  }
