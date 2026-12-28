package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * `MAKE_DATE(y, m, d)` and `LAST_DAY(d)`, bound as `MakeDate` and `LastDay` nodes. Every query
 * runs through [[SqlQueryCheck.duckPaths]] (optimize on and off, the row path, and the DuckDB
 * oracle), reading dates back through `extract` parts, since the oracle maps a DATE result to an
 * epoch-day int. A pinned [[SqlQueryCheck.samePaths]] check pins the `Date` result kind itself.
 * Parts include leap Februaries, a leap century year, nulls, and int64 parts. An invalid date
 * refuses at collect, like DuckDB's conversion error.
 */
final class TestMakeDateLastDay827 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def day(text: String): Int =
    DateRule.parseDay(text).getOrElse(sys.error(text))

  private def stamp(text: String): Long =
    DateRule.parseMicros(text).getOrElse(sys.error(text))

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4), Cell.Int32(5)),
          ),
          input(
            "y",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(2024),
              Cell.Int32(2023),
              Cell.Int32(2000),
              Cell.Int32(2024),
              Cell.Null,
            ),
          ),
          input(
            "m",
            ColumnKind.Int32,
            Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(2), Cell.Int32(1), Cell.Int32(1)),
          ),
          input(
            "d",
            ColumnKind.Int32,
            Vector(Cell.Int32(29), Cell.Int32(28), Cell.Int32(29), Cell.Int32(15), Cell.Int32(1)),
          ),
          input(
            "yj",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(2024L),
              Cell.Int64(2023L),
              Cell.Int64(2024L),
              Cell.Null,
              Cell.Int64(1999L),
            ),
          ),
          input(
            "day",
            ColumnKind.Date,
            Vector(
              Cell.Date(day("2024-02-15")),
              Cell.Date(day("2023-02-15")),
              Cell.Date(day("2024-12-31")),
              Cell.Null,
              Cell.Date(day("2024-01-31")),
            ),
          ),
          input(
            "ts",
            ColumnKind.Timestamp,
            Vector(
              Cell.Timestamp(stamp("2024-02-15 10:30:00")),
              Cell.Timestamp(stamp("2023-02-15 00:00:00")),
              Cell.Timestamp(stamp("2024-12-31 23:59:59")),
              Cell.Null,
              Cell.Timestamp(stamp("2024-01-31 12:00:00")),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "make_date" should "build a date from int parts, keeping a null part null" in {
    agreePaths(
      "select k, extract(year from make_date(y, m, d)) as y, extract(month from make_date(y, m, d)) as m, extract(day from make_date(y, m, d)) as dd from w order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(2), Cell.Int32(29)),
        Vector(Cell.Int32(2), Cell.Int32(2023), Cell.Int32(2), Cell.Int32(28)),
        Vector(Cell.Int32(3), Cell.Int32(2000), Cell.Int32(2), Cell.Int32(29)),
        Vector(Cell.Int32(4), Cell.Int32(2024), Cell.Int32(1), Cell.Int32(15)),
        Vector(Cell.Int32(5), Cell.Null, Cell.Null, Cell.Null),
      ),
      tables,
    ) should include("WideCompute")
  }

  it should "accept int64 parts beside int parts" in {
    agree(
      "select k, extract(year from make_date(yj, m, d)) as y, extract(day from make_date(yj, m, d)) as dd from w order by k",
    )
  }

  it should "build a date from literals, including a leap century year" in {
    agree(
      "select k, extract(day from make_date(2024, 2, 29)) as a, extract(day from make_date(2000, 2, 29)) as b, extract(day from make_date(1900, 2, 28)) as c from w order by k",
    )
  }

  it should "return a Date" in {
    val (columnar, _) = samePaths(
      "select k, make_date(y, m, d) as md, last_day(day) as ld from w order by k",
      tables,
    )
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Date(day("2024-02-29")), Cell.Date(day("2024-02-29"))),
      Vector(Cell.Int32(2), Cell.Date(day("2023-02-28")), Cell.Date(day("2023-02-28"))),
      Vector(Cell.Int32(3), Cell.Date(day("2000-02-29")), Cell.Date(day("2024-12-31"))),
      Vector(Cell.Int32(4), Cell.Date(day("2024-01-15")), Cell.Null),
      Vector(Cell.Int32(5), Cell.Null, Cell.Date(day("2024-01-31"))),
    )
  }

  "last_day" should "give the last day of a date, keeping a null null" in {
    agreePaths(
      "select k, extract(year from last_day(day)) as y, extract(month from last_day(day)) as m, extract(day from last_day(day)) as dd from w order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2024), Cell.Int32(2), Cell.Int32(29)),
        Vector(Cell.Int32(2), Cell.Int32(2023), Cell.Int32(2), Cell.Int32(28)),
        Vector(Cell.Int32(3), Cell.Int32(2024), Cell.Int32(12), Cell.Int32(31)),
        Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(2024), Cell.Int32(1), Cell.Int32(31)),
      ),
      tables,
    ) should include("WideCompute")
  }

  it should "give the last day of a timestamp" in {
    agree(
      "select k, extract(day from last_day(ts)) as dd, extract(month from last_day(ts)) as m from w order by k",
    )
  }

  it should "keep a null literal null" in {
    agree(
      "select k, extract(year from make_date(null, 1, 1)) as a, extract(year from last_day(null)) as b from w order by k",
    )
  }

  "an invalid make_date" should "refuse, not wrap" in {
    refusedAtCollect("select make_date(2023, 2, 29) from w", "is not a calendar date", tables)
    refusedAtCollect("select make_date(y, 13, 1) from w", "is not a calendar date", tables)
    refusedAtCollect("select make_date(2024, 2, 30) from w", "is not a calendar date", tables)
  }

  "a wrong kind" should "name the kind" in {
    refused("select last_day(k) from w", "last_day of Int32 is not supported", tables)
    refused(
      "select make_date(2024.5, 1, 1) from w",
      "make_date of Decimal(5,1) is not supported",
      tables,
    )
  }

  "an existing date part" should "still match DuckDB" in {
    agree("select k, year(day) as y, month(day) as m from w order by k")
  }
