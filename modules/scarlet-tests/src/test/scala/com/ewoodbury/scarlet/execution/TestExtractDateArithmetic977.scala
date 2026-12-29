package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 977: EXTRACT and date_part over date and timestamp columns, verified with
 * [[SqlQueryCheck.agreePaths]] (optimize on/off, row path, DuckDB oracle). Interval arithmetic on
 * a column (`d + interval 1 day`) and `epoch` stay refused by name: shifting a column by an
 * interval needs a new `ColumnExpr` shift node with wide and row kernels, outside the named
 * `SqlDate`/`SqlDateDiff` files. The refusals and DuckDB's expected answers are recorded in the
 * assignment's `## Results`.
 */
final class TestExtractDateArithmetic977 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def micros(text: String): Long =
    LocalDateTime.parse(text).toInstant(java.time.ZoneOffset.UTC).toEpochMilli * 1000L

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "d",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("2024-03-01")),
            Cell.Date(day("2023-12-31")),
            Cell.Date(day("1969-12-31")),
            Cell.Null,
            Cell.Date(day("2024-01-15")),
            Cell.Date(day("2024-03-01")),
          ),
        ),
        input(
          "ts",
          ColumnKind.Timestamp,
          Vector(
            Cell.Timestamp(micros("2024-02-29T23:59:58")),
            Cell.Timestamp(micros("2023-12-31T00:00:01")),
            Cell.Timestamp(micros("1969-12-31T23:59:59")),
            Cell.Timestamp(micros("2024-03-01T12:30:45")),
            Cell.Null,
            Cell.Timestamp(micros("2024-01-15T06:00:00")),
            Cell.Timestamp(micros("2024-03-01T12:30:45")),
          ),
        ),
      ),
      2,
    ),
  )

  "EXTRACT parts over a date column" should "agree with DuckDB, leap day and pre-1970 included" in {
    val _ = agreePaths(
      "select extract(year from d) as y from t order by y nulls last",
      List(
        Vector(Cell.Int32(1969)),
        Vector(Cell.Int32(2023)),
        Vector(Cell.Int32(2024)),
        Vector(Cell.Int32(2024)),
        Vector(Cell.Int32(2024)),
        Vector(Cell.Int32(2024)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(month from d) as m from t order by m nulls last",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(12)),
        Vector(Cell.Int32(12)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(dow from d) as w from t order by w nulls last",
      List(
        Vector(Cell.Int32(0)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(doy from d) as y from t order by y nulls last",
      List(
        Vector(Cell.Int32(15)),
        Vector(Cell.Int32(60)),
        Vector(Cell.Int32(61)),
        Vector(Cell.Int32(61)),
        Vector(Cell.Int32(365)),
        Vector(Cell.Int32(365)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(week from d) as w from t order by w nulls last",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(9)),
        Vector(Cell.Int32(9)),
        Vector(Cell.Int32(9)),
        Vector(Cell.Int32(52)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(quarter from d) as q from t order by q nulls last",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  "EXTRACT parts over a timestamp column" should "agree with DuckDB" in {
    val _ = agreePaths(
      "select extract(day from ts) as dd from t order by dd nulls last",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(15)),
        Vector(Cell.Int32(29)),
        Vector(Cell.Int32(31)),
        Vector(Cell.Int32(31)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(hour from ts) as h from t order by h nulls last",
      List(
        Vector(Cell.Int32(0)),
        Vector(Cell.Int32(6)),
        Vector(Cell.Int32(12)),
        Vector(Cell.Int32(12)),
        Vector(Cell.Int32(23)),
        Vector(Cell.Int32(23)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(minute from ts) as m from t order by m nulls last",
      List(
        Vector(Cell.Int32(0)),
        Vector(Cell.Int32(0)),
        Vector(Cell.Int32(30)),
        Vector(Cell.Int32(30)),
        Vector(Cell.Int32(59)),
        Vector(Cell.Int32(59)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(second from ts) as s from t order by s nulls last",
      List(
        Vector(Cell.Int32(0)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(45)),
        Vector(Cell.Int32(45)),
        Vector(Cell.Int32(58)),
        Vector(Cell.Int32(59)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(month from ts) as m from t order by m nulls last",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(12)),
        Vector(Cell.Int32(12)),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  "date_part over a date column" should "agree with DuckDB" in {
    val _ = agreePaths(
      "select date_part('year', d) as y from t order by y nulls last",
      List(
        Vector(Cell.Int32(1969)),
        Vector(Cell.Int32(2023)),
        Vector(Cell.Int32(2024)),
        Vector(Cell.Int32(2024)),
        Vector(Cell.Int32(2024)),
        Vector(Cell.Int32(2024)),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select date_part('dow', d) as w from t order by w nulls last",
      List(
        Vector(Cell.Int32(0)),
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Int32(5)),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  "EXTRACT in a WHERE, CASE and ORDER BY" should "agree with DuckDB" in {
    val _ = agreePaths(
      "select extract(doy from d) as y from t where extract(year from d) = 2024 order by y",
      List(
        Vector(Cell.Int32(15)),
        Vector(Cell.Int32(60)),
        Vector(Cell.Int32(61)),
        Vector(Cell.Int32(61)),
      ),
      input,
    )
    val _ = agreePaths(
      "select case when extract(month from d) = 3 then 'mar' else 'other' end as c from t order by c",
      List(
        Vector(Cell.Utf8("mar")),
        Vector(Cell.Utf8("mar")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("other")),
      ),
      input,
    )
    val _ = agreePaths(
      "select extract(doy from d) as y, extract(month from d) as m from t " +
        "order by y nulls last, m",
      List(
        Vector(Cell.Int32(15), Cell.Int32(1)),
        Vector(Cell.Int32(60), Cell.Int32(2)),
        Vector(Cell.Int32(61), Cell.Int32(3)),
        Vector(Cell.Int32(61), Cell.Int32(3)),
        Vector(Cell.Int32(365), Cell.Int32(12)),
        Vector(Cell.Int32(365), Cell.Int32(12)),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
  }

  "EXTRACT grouped by day of week" should "count each key, nulls in one group" in {
    agreePaths(
      "select extract(dow from d) as w, count(*) as c from t group by extract(dow from d) order by w nulls last",
      List(
        Vector(Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      input,
    )
  }

  "EXTRACT over a column interval" should "be refused by name" in {
    refused(
      "select extract(year from d + interval 1 day) as y from t order by y nulls last",
      "an interval is not supported",
      input,
    )
    refused(
      "select extract(month from d - interval 1 day) as m from t order by m nulls last",
      "an interval is not supported",
      input,
    )
    refused(
      "select extract(hour from ts - interval 30 minute) as h from t order by h nulls last",
      "an interval is not supported",
      input,
    )
    refused(
      "select extract(second from ts + interval 90 second) as s from t order by s nulls last",
      "an interval is not supported",
      input,
    )
    refused(
      "select extract(minute from ts - interval 1 hour) as m from t order by m nulls last",
      "an interval is not supported",
      input,
    )
    refused(
      "select d from t where extract(year from d + interval 1 day) = 2024 order by d",
      "an interval is not supported",
      input,
    )
    refused(
      "select case when extract(month from d + interval 1 day) = 3 then 'mar' else 'other' end as c from t order by c",
      "an interval is not supported",
      input,
    )
  }

  "EXTRACT epoch" should "be refused by name" in {
    refused(
      "select extract(epoch from ts) as e from t order by e nulls last",
      "EXTRACT is not supported",
      input,
    )
  }
