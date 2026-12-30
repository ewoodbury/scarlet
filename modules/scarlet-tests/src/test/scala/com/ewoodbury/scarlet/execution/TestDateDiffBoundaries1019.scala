package com.ewoodbury.scarlet.execution

import java.time.LocalDate

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `DATE_DIFF` at boundaries (month end, leap day, year end, before 1970), across joins, reversed
 * and equal dates, inside `CASE`, in `WHERE`/`HAVING`, combined with `LAST_DAY` and `MAKE_DATE`,
 * and with nulls, verified with [[SqlQueryCheck.agreePaths]] against DuckDB. The result counts
 * part boundaries crossed, not elapsed whole units.
 */
final class TestDateDiffBoundaries1019 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val a: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
      input(
        "da",
        ColumnKind.Date,
        Vector(
          Cell.Date(day("2024-02-29")),
          Cell.Date(day("2023-01-31")),
          Cell.Date(day("2023-12-31")),
          Cell.Date(day("1969-12-31")),
          Cell.Date(day("2024-01-15")),
          Cell.Null,
          Cell.Date(day("2023-03-01")),
          Cell.Date(day("2024-03-01")),
        ),
      ),
    ),
    2,
  )

  private val b: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("nid", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
      input(
        "db",
        ColumnKind.Date,
        Vector(
          Cell.Date(day("2024-03-01")),
          Cell.Date(day("2023-02-28")),
          Cell.Date(day("2024-01-01")),
          Cell.Date(day("1970-01-01")),
          Cell.Null,
          Cell.Date(day("2023-03-01")),
          Cell.Date(day("2025-01-01")),
          Cell.Date(day("2023-01-31")),
        ),
      ),
    ),
    2,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.nullableDates("da", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableDates("db", Array.empty[Int], Array.empty[Boolean]),
    ),
    1,
  )

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("tid", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2))),
      input(
        "ts",
        ColumnKind.Timestamp,
        Vector(Cell.Timestamp(86400000000L), Cell.Timestamp(172800000000L)),
      ),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("a" -> a, "b" -> b, "empty" -> empty, "t" -> t)

  private val m: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("tid", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2))),
      input(
        "d",
        ColumnKind.Date,
        Vector(Cell.Date(day("2024-01-02")), Cell.Date(day("2024-12-31"))),
      ),
      input(
        "ts",
        ColumnKind.Timestamp,
        Vector(
          Cell.Timestamp(day("2024-01-02").toLong * 86400000000L),
          Cell.Timestamp(day("2024-01-01").toLong * 86400000000L),
        ),
      ),
      input(
        "ts2",
        ColumnKind.Timestamp,
        Vector(
          Cell.Timestamp(day("2024-02-01").toLong * 86400000000L),
          Cell.Timestamp(day("2025-01-01").toLong * 86400000000L),
        ),
      ),
    ),
    1,
  )

  private val tablesM: Map[String, Dataset[Row]] = tables + ("m" -> m)

  private def i64(value: Long): Cell = Cell.Int64(value)

  "day diff across a join" should "count epoch days, including pre-1970 and nulls" in {
    agreePaths(
      "select a.id, date_diff('day', a.da, b.db) as d from a join b on a.id = b.nid order by a.id",
      List(
        Vector(Cell.Int32(1), i64(1L)),
        Vector(Cell.Int32(2), i64(28L)),
        Vector(Cell.Int32(3), i64(1L)),
        Vector(Cell.Int32(4), i64(1L)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), i64(672L)),
        Vector(Cell.Int32(8), i64(-395L)),
      ),
      tables,
    )
  }

  "month diff across a join" should "count month boundaries crossed" in {
    agreePaths(
      "select a.id, date_diff('month', a.da, b.db) as d from a join b on a.id = b.nid order by a.id",
      List(
        Vector(Cell.Int32(1), i64(1L)),
        Vector(Cell.Int32(2), i64(1L)),
        Vector(Cell.Int32(3), i64(1L)),
        Vector(Cell.Int32(4), i64(1L)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), i64(22L)),
        Vector(Cell.Int32(8), i64(-14L)),
      ),
      tables,
    )
  }

  "year diff across a join" should "count year boundaries crossed" in {
    agreePaths(
      "select a.id, date_diff('year', a.da, b.db) as d from a join b on a.id = b.nid order by a.id",
      List(
        Vector(Cell.Int32(1), i64(0L)),
        Vector(Cell.Int32(2), i64(0L)),
        Vector(Cell.Int32(3), i64(1L)),
        Vector(Cell.Int32(4), i64(1L)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), i64(2L)),
        Vector(Cell.Int32(8), i64(-1L)),
      ),
      tables,
    )
  }

  "reversed day diff" should "negate the forward diff" in {
    agreePaths(
      "select a.id, date_diff('day', b.db, a.da) as d from a join b on a.id = b.nid order by a.id",
      List(
        Vector(Cell.Int32(1), i64(-1L)),
        Vector(Cell.Int32(2), i64(-28L)),
        Vector(Cell.Int32(3), i64(-1L)),
        Vector(Cell.Int32(4), i64(-1L)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), i64(-672L)),
        Vector(Cell.Int32(8), i64(395L)),
      ),
      tables,
    )
  }

  "equal dates" should "diff to zero, null to null" in {
    agreePaths(
      "select id, date_diff('day', da, da) as d from a order by id",
      List(
        Vector(Cell.Int32(1), i64(0L)),
        Vector(Cell.Int32(2), i64(0L)),
        Vector(Cell.Int32(3), i64(0L)),
        Vector(Cell.Int32(4), i64(0L)),
        Vector(Cell.Int32(5), i64(0L)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), i64(0L)),
        Vector(Cell.Int32(8), i64(0L)),
      ),
      tables,
    )
  }

  "DATE_DIFF in a CASE" should "take the else arm on null comparisons" in {
    agreePaths(
      "select a.id, case when date_diff('month', a.da, b.db) > 0 then 1 else 0 end as flag from a join b on a.id = b.nid order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(0)),
        Vector(Cell.Int32(6), Cell.Int32(0)),
        Vector(Cell.Int32(7), Cell.Int32(1)),
        Vector(Cell.Int32(8), Cell.Int32(0)),
      ),
      tables,
    )
  }

  "DATE_DIFF in WHERE" should "filter on the computed diff" in {
    agreePaths(
      "select a.id, date_diff('day', a.da, b.db) as d from a join b on a.id = b.nid where date_diff('day', a.da, b.db) >= 30 order by a.id",
      List(Vector(Cell.Int32(7), i64(672L))),
      tables,
    )
  }

  "DATE_DIFF over a derived table" should "agree with DuckDB" in {
    agreePaths(
      "select d.id, d.dd from (select id, date_diff('day', da, date '2024-01-01') as dd from a) d join b on b.nid = d.id where d.dd > 0 order by d.id",
      List(
        Vector(Cell.Int32(2), i64(335L)),
        Vector(Cell.Int32(3), i64(1L)),
        Vector(Cell.Int32(4), i64(19724L)),
        Vector(Cell.Int32(7), i64(306L)),
      ),
      tables,
    )
  }

  "DATE_DIFF to LAST_DAY" should "count to the month end" in {
    agreePaths(
      "select id, date_diff('day', da, last_day(da)) as d from a order by id",
      List(
        Vector(Cell.Int32(1), i64(0L)),
        Vector(Cell.Int32(2), i64(0L)),
        Vector(Cell.Int32(3), i64(0L)),
        Vector(Cell.Int32(4), i64(0L)),
        Vector(Cell.Int32(5), i64(16L)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), i64(30L)),
        Vector(Cell.Int32(8), i64(30L)),
      ),
      tables,
    )
  }

  "DATE_DIFF from MAKE_DATE" should "agree with DuckDB" in {
    agreePaths(
      "select id, date_diff('day', make_date(2024, 2, 29), da) as d from a order by id",
      List(
        Vector(Cell.Int32(1), i64(0L)),
        Vector(Cell.Int32(2), i64(-394L)),
        Vector(Cell.Int32(3), i64(-60L)),
        Vector(Cell.Int32(4), i64(-19783L)),
        Vector(Cell.Int32(5), i64(-45L)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), i64(-365L)),
        Vector(Cell.Int32(8), i64(1L)),
      ),
      tables,
    )
  }

  "DATE_DIFF in HAVING" should "stay refused, in SqlGroup" in {
    // DuckDB returns ids 1, 2, 3, 4, 5, 7, 8 (each count 1); SqlGroup's HAVING compare takes
    // no function of aggregates.
    refused(
      "select id, count(*) as c from a group by id having date_diff('day', min(da), max(da)) >= 0 order by id",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "DATE_DIFF on an empty input" should "give no rows" in {
    agreePaths(
      "select id, date_diff('day', da, db) as d from empty order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "DATE_DIFF on TIMESTAMPs" should "cast each side to its day" in {
    agreePaths(
      "select tid, date_diff('day', ts, ts) as d from t order by tid",
      List(Vector(Cell.Int32(1), i64(0L)), Vector(Cell.Int32(2), i64(0L))),
      tables,
    )
    agreePaths(
      "select tid, datediff('month', ts, ts) as d from t order by tid",
      List(Vector(Cell.Int32(1), i64(0L)), Vector(Cell.Int32(2), i64(0L))),
      tables,
    )
    agreePaths(
      "select tid, datediff('year', ts, ts) as d from t order by tid",
      List(Vector(Cell.Int32(1), i64(0L)), Vector(Cell.Int32(2), i64(0L))),
      tables,
    )
    agreePaths(
      "select tid, date_diff('day', d, ts) as d from m order by tid",
      List(Vector(Cell.Int32(1), i64(0L)), Vector(Cell.Int32(2), i64(-365L))),
      tablesM,
    )
    agreePaths(
      "select tid, date_diff('day', ts, d) as d from m order by tid",
      List(Vector(Cell.Int32(1), i64(0L)), Vector(Cell.Int32(2), i64(365L))),
      tablesM,
    )
    agreePaths(
      "select tid, date_diff('month', d, ts2) as d from m order by tid",
      List(Vector(Cell.Int32(1), i64(1L)), Vector(Cell.Int32(2), i64(1L))),
      tablesM,
    )
    agreePaths(
      "select tid, date_diff('year', d, ts2) as d from m order by tid",
      List(Vector(Cell.Int32(1), i64(0L)), Vector(Cell.Int32(2), i64(1L))),
      tablesM,
    )
    agreePaths(
      "select tid, date_diff('day', ts, ts2) as d from m order by tid",
      List(Vector(Cell.Int32(1), i64(30L)), Vector(Cell.Int32(2), i64(366L))),
      tablesM,
    )
  }

end TestDateDiffBoundaries1019
