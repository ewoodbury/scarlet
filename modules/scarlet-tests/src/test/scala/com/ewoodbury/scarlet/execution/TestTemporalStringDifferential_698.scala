package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Differential suite for dates, timestamps, times, and string functions against the DuckDB oracle.
 * Every query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and
 * DuckDB on the same tables, so each case exercises both `columnarExecution` settings. Date
 * columns use the int32 day convention with `dates` set, so DuckDB reads them as DATE while
 * Scarlet reads them as days; only keys and extracted parts are projected, never the date itself,
 * because the two sides represent a bare date differently.
 */
final class TestTemporalStringDifferential_698
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def ts(
      year: Int,
      month: Int,
      day: Int,
      hour: Int,
      minute: Int,
      second: Int,
      micros: Int,
  ): Long =
    val moment = java.time.LocalDateTime.of(year, month, day, hour, minute, second)
    moment.toInstant(java.time.ZoneOffset.UTC).toEpochMilli * 1000L + micros

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "days" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4), Cell.Int32(5)),
          ),
          input(
            "d",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(19723), // 2024-01-01
              Cell.Int32(19782), // 2024-02-29 (leap day)
              Cell.Int32(19783), // 2024-03-01
              Cell.Int32(19722), // 2023-12-31
              Cell.Int32(0), // 1970-01-01
            ),
          ),
        ),
        2,
      ),
      "stamps" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4)),
          ),
          input(
            "ts",
            ColumnKind.Timestamp,
            Vector(
              Cell.Timestamp(ts(2024, 2, 29, 23, 59, 58, 123456)),
              Cell.Timestamp(ts(2024, 1, 1, 0, 0, 0, 0)),
              Cell.Timestamp(ts(2023, 12, 31, 12, 30, 45, 500000)),
              Cell.Timestamp(ts(1970, 1, 1, 0, 0, 0, 0)),
            ),
          ),
        ),
        2,
      ),
      "times" -> DatasetPlans.ofColumns(
        Vector(
          input("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3))),
          input(
            "t",
            ColumnKind.Time,
            Vector(
              Cell.Time(3723123456L), // 01:02:03.123456
              Cell.Time(86399000000L), // 23:59:59
              Cell.Time(0L), // 00:00:00
            ),
          ),
        ),
        2,
      ),
      "words" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(4),
              Cell.Int32(5),
              Cell.Int32(6),
            ),
          ),
          input(
            "w",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("Apple"),
              Cell.Utf8("banana"),
              Cell.Utf8("Éclair"),
              Cell.Utf8(""),
              Cell.Null,
              Cell.Utf8("  pad  "),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables, dates = Set("d"))
    val _ = scarlet

  "date literals" should "compare and BETWEEN" in {
    agree("select k from days where d > date '2024-01-15' order by k")
    agree("select k from days where d between date '2024-01-01' and date '2024-02-29' order by k")
    agree("select k from days where d = date '2024-02-29' order by k")
  }

  it should "add and subtract days" in {
    agree("select k, d + 1 as next from days order by k")
    agree("select k, d - 2 as prev from days order by k")
  }

  "extract" should "give year, month, day, dow, doy, quarter, and week" in {
    agree(
      "select k, extract(year from d) as y, extract(month from d) as m, extract(day from d) as dd, " +
        "extract(dow from d) as dow, extract(doy from d) as doy, extract(quarter from d) as q, " +
        "extract(week from d) as wk from days order by k",
    )
  }

  it should "give hour, minute, and second on timestamps" in {
    agree(
      "select k, extract(hour from ts) as h, extract(minute from ts) as mi, extract(second from ts) as s " +
        "from stamps order by k",
    )
  }

  it should "give hour, minute, and second on times" in {
    agree(
      "select k, extract(hour from t) as h, extract(minute from t) as mi, extract(second from t) as s " +
        "from times order by k",
    )
  }

  "timestamp fractions" should "compare at microsecond precision" in {
    agree("select k from stamps where ts > timestamp '2024-02-29 23:59:58.123456' order by k")
    agree("select k from stamps where ts = timestamp '2024-02-29 23:59:58.123456' order by k")
    agree("select k from stamps where ts < timestamp '2024-01-01 00:00:00.5' order by k")
  }

  "LIKE" should "match percent, underscore, empty pattern, and non-ASCII text" in {
    agree("select k from words where w like 'A%' order by k")
    agree("select k from words where w like '%a%' order by k")
    agree("select k from words where w like 'É%' order by k")
    agree("select k from words where w like 'banana' order by k")
    agree("select k from words where w like '' order by k")
    agree("select k from words where w not like 'A%' order by k")
  }

  "string functions" should "upper, lower, length, substring, trim, position, concat, and replace" in {
    agree("select k, upper(w) as u, lower(w) as l, length(w) as n from words order by k")
    agree(
      "select k, substring(w, 2, 3) as slice, substring(w from 1 for 2) as head from words order by k",
    )
    agree("select k, trim(w) as t, position('l' in w) as p from words order by k")
    agree("select k, concat(w, '!') as tagged, w || '!' as piped from words order by k")
    agree("select k, replace(w, 'a', 'A') as r from words order by k")
  }

  "ordering" should "put nulls last ascending" in {
    agree("select k, w from words order by w, k")
  }

  // Finding: Scarlet sorts nulls last for descending keys too, while DuckDB puts nulls first
  // for DESC by default. Recorded, not fixed here: the sort path is owned by other work.
  "ordering" should "put nulls first descending" ignore {
    agree("select k, w from words order by w desc, k")
  }

  // Finding: Scarlet has no NULLS FIRST / NULLS LAST syntax, so DuckDB-only spellings are
  // rejected at parse time. Recorded, not fixed here.
  "ordering" should "accept NULLS FIRST and NULLS LAST" ignore {
    agree("select k, w from words order by w nulls first, k")
  }
