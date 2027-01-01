package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1165: `date_trunc` and `extract` across month, year and leap-day boundaries, with
 * NULLs and duplicates, through [[SqlQueryCheck.agreePaths]] against the DuckDB oracle. Only
 * `minute` truncation works in Scarlet; every other unit is refused by name, as is a join on a
 * truncated date. `extract` values agree (Scarlet returns `Int32`, DuckDB `Int64`; the oracle
 * compares numerically). `date_trunc` on a `Date` and in filters is covered by 957 and 1106.
 */
final class TestDateTruncBoundaries1165 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def micros(text: String): Long =
    LocalDateTime
      .parse(text.replace(' ', 'T'))
      .toInstant(java.time.ZoneOffset.UTC)
      .toEpochMilli * 1000L

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "d",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("2024-03-01")),
            Cell.Date(day("2023-12-31")),
            Cell.Date(day("2024-01-01")),
            Cell.Null,
            Cell.Date(day("2023-02-28")),
            Cell.Date(day("2024-12-31")),
            Cell.Date(day("2025-01-01")),
          ),
        ),
        input(
          "ts",
          ColumnKind.Timestamp,
          Vector(
            Cell.Timestamp(micros("2024-02-29 23:59:59")),
            Cell.Timestamp(micros("2024-03-01 00:00:00")),
            Cell.Timestamp(micros("2023-12-31 23:59:59")),
            Cell.Timestamp(micros("2024-01-01 00:00:00")),
            Cell.Null,
            Cell.Timestamp(micros("2023-02-28 12:30:45")),
            Cell.Timestamp(micros("2024-12-31 23:59:59")),
            Cell.Timestamp(micros("2025-01-01 00:00:00")),
          ),
        ),
      ),
      2,
    ),
    "other" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "od",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("2024-01-01")),
            Cell.Date(day("2025-01-01")),
          ),
        ),
        input(
          "ots",
          ColumnKind.Timestamp,
          Vector(
            Cell.Timestamp(micros("2024-02-29 00:00:00")),
            Cell.Timestamp(micros("2024-01-01 00:00:00")),
            Cell.Timestamp(micros("2025-01-01 00:00:00")),
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty[Cell]),
        input("d", ColumnKind.Date, Vector.empty[Cell]),
        input("ts", ColumnKind.Timestamp, Vector.empty[Cell]),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, rows, tables)

  "date_trunc to the minute" should "match DuckDB across boundaries" in {
    agree(
      "select k, date_trunc('minute', ts) from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Timestamp(micros("2024-02-29 23:59:00"))),
        Vector(Cell.Int32(2), Cell.Timestamp(micros("2024-03-01 00:00:00"))),
        Vector(Cell.Int32(3), Cell.Timestamp(micros("2023-12-31 23:59:00"))),
        Vector(Cell.Int32(4), Cell.Timestamp(micros("2024-01-01 00:00:00"))),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Timestamp(micros("2023-02-28 12:30:00"))),
        Vector(Cell.Int32(7), Cell.Timestamp(micros("2024-12-31 23:59:00"))),
        Vector(Cell.Int32(8), Cell.Timestamp(micros("2025-01-01 00:00:00"))),
      ),
    )
    agree(
      "select date_trunc('minute', ts) as v, count(*) as c from t group by date_trunc('minute', ts) order by v",
      List(
        Vector(Cell.Timestamp(micros("2023-02-28 12:30:00")), Cell.Int64(1L)),
        Vector(Cell.Timestamp(micros("2023-12-31 23:59:00")), Cell.Int64(1L)),
        Vector(Cell.Timestamp(micros("2024-01-01 00:00:00")), Cell.Int64(1L)),
        Vector(Cell.Timestamp(micros("2024-02-29 23:59:00")), Cell.Int64(1L)),
        Vector(Cell.Timestamp(micros("2024-03-01 00:00:00")), Cell.Int64(1L)),
        Vector(Cell.Timestamp(micros("2024-12-31 23:59:00")), Cell.Int64(1L)),
        Vector(Cell.Timestamp(micros("2025-01-01 00:00:00")), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
    agree("select k, date_trunc('minute', ts) from empty order by k", List.empty)
  }

  "date_trunc to other units" should "be refused by name" in {
    // DuckDB truncates to day, month, quarter, year and hour; Scarlet only floors to a minute.
    refusedAtCollect(
      "select k, date_trunc('day', d) from t order by k",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, date_trunc('day', ts) from t order by k",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, date_trunc('month', d) from t order by k",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, date_trunc('month', ts) from t order by k",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, date_trunc('quarter', ts) from t order by k",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, date_trunc('year', ts) from t order by k",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, date_trunc('year', d) from t order by k",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select k, date_trunc('hour', ts) from t order by k",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select date_trunc('day', ts) as v, count(*) as c from t group by date_trunc('day', ts) order by v",
      "a string is not supported",
      tables,
    )
    refusedAtCollect(
      "select k from t where date_trunc('day', ts) = date '2024-02-29' order by k",
      "a string is not supported",
      tables,
    )
  }

  "date_trunc to a minute beside a timestamp literal" should "agree with DuckDB" in {
    duckPaths(
      "select k from t where date_trunc('minute', ts) = timestamp '2024-02-29 23:59:00' order by k",
      tables,
    )
  }

  "joins on truncated dates" should "be refused by name" in {
    refusedAtCollect(
      "select t.k from t join other on date_trunc('day', t.ts) = other.ots order by t.k",
      "that SQL syntax is not supported",
      tables,
    )
    refusedAtCollect(
      "select t.k from t join other on date_trunc('month', t.d) = other.od order by t.k",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "extract over dates and timestamps" should "match DuckDB across boundaries" in {
    agree(
      "select k, extract(day from d) from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(29)),
        Vector(Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(3), Cell.Int32(31)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int32(28)),
        Vector(Cell.Int32(7), Cell.Int32(31)),
        Vector(Cell.Int32(8), Cell.Int32(1)),
      ),
    )
    agree(
      "select k, extract(year from d) from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2024)),
        Vector(Cell.Int32(2), Cell.Int32(2024)),
        Vector(Cell.Int32(3), Cell.Int32(2023)),
        Vector(Cell.Int32(4), Cell.Int32(2024)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int32(2023)),
        Vector(Cell.Int32(7), Cell.Int32(2024)),
        Vector(Cell.Int32(8), Cell.Int32(2025)),
      ),
    )
    agree(
      "select k, extract(doy from d) from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(60)),
        Vector(Cell.Int32(2), Cell.Int32(61)),
        Vector(Cell.Int32(3), Cell.Int32(365)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int32(59)),
        Vector(Cell.Int32(7), Cell.Int32(366)),
        Vector(Cell.Int32(8), Cell.Int32(1)),
      ),
    )
    agree(
      "select k, extract(dow from d) from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(4)),
        Vector(Cell.Int32(2), Cell.Int32(5)),
        Vector(Cell.Int32(3), Cell.Int32(0)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int32(2)),
        Vector(Cell.Int32(7), Cell.Int32(2)),
        Vector(Cell.Int32(8), Cell.Int32(3)),
      ),
    )
    agree(
      "select k, extract(hour from ts) from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(23)),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(23)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int32(12)),
        Vector(Cell.Int32(7), Cell.Int32(23)),
        Vector(Cell.Int32(8), Cell.Int32(0)),
      ),
    )
  }

  "grouping by extract" should "match DuckDB" in {
    agree(
      "select extract(year from ts) as y, count(*) as c from t group by extract(year from ts) order by y",
      List(
        Vector(Cell.Int32(2023), Cell.Int64(2L)),
        Vector(Cell.Int32(2024), Cell.Int64(4L)),
        Vector(Cell.Int32(2025), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
    agree(
      "select extract(month from d) as m, count(*) as c from t group by extract(month from d) order by m",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(12), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }
