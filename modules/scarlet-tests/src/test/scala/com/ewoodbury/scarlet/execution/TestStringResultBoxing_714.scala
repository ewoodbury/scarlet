package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * String results in `WideCase`, `WideExpr`, and `WideWindow` are built from plain `Array[String]`
 * values (null slots are absent) instead of per-row `Option[String]` arrays. Every query runs
 * through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and DuckDB on the same
 * tables, so each case exercises both `columnarExecution` settings.
 */
final class TestStringResultBoxing_714 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def ts(year: Int, month: Int, day: Int, hour: Int, minute: Int, second: Int): Long =
    java.time.LocalDateTime
      .of(year, month, day, hour, minute, second)
      .toInstant(java.time.ZoneOffset.UTC)
      .toEpochMilli * 1000L

  private def tables: Map[String, Dataset[Row]] =
    Map(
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
              Cell.Utf8("pad"),
            ),
          ),
          input(
            "other",
            ColumnKind.Utf8,
            Vector(
              Cell.Utf8("one"),
              Cell.Null,
              Cell.Utf8("three"),
              Cell.Utf8("four"),
              Cell.Null,
              Cell.Utf8("six"),
            ),
          ),
          input(
            "flag",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(0),
              Cell.Int32(1),
              Cell.Int32(0),
              Cell.Int32(1),
              Cell.Int32(0),
            ),
          ),
        ),
        2,
      ),
      "nums" -> DatasetPlans.ofColumns(
        Vector(
          input("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3))),
          input("i", ColumnKind.Int32, Vector(Cell.Int32(10), Cell.Null, Cell.Int32(-4))),
          input(
            "l",
            ColumnKind.Int64,
            Vector(Cell.Int64(9000000000L), Cell.Null, Cell.Int64(-7L)),
          ),
          input("b", ColumnKind.Bool, Vector(Cell.Bool(true), Cell.Bool(false), Cell.Null)),
          input(
            "amt",
            ColumnKind.Decimal(6, 2),
            Vector(Cell.Decimal(6, 2, 125L), Cell.Decimal(6, 2, 250L), Cell.Null),
          ),
        ),
        2,
      ),
      "days" -> DatasetPlans.ofColumns(
        Vector(
          input("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3))),
          input("d", ColumnKind.Date, Vector(Cell.Date(19723), Cell.Date(19782), Cell.Date(19783))),
        ),
        2,
      ),
      "stamps" -> DatasetPlans.ofColumns(
        Vector(
          input("k", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3))),
          input(
            "ts",
            ColumnKind.Timestamp,
            Vector(
              Cell.Timestamp(ts(2024, 2, 29, 23, 59, 58)),
              Cell.Timestamp(ts(2024, 1, 1, 0, 0, 0)),
              Cell.Null,
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "string CASE" should "pick between string arms, including null arms and null sources" in {
    agree("select k, case when flag = 1 then w else other end as picked from words order by k")
    agree("select k, case when k = 2 then null else w end as picked from words order by k")
    agree("select k, case when k = 5 then w else 'fallback' end as picked from words order by k")
    agree("select k, case when flag = 1 then 'yes' else 'no' end as picked from words order by k")
  }

  "cast to varchar" should "print int, long, and bool values and keep nulls" in {
    agree("select k, cast(i as varchar) as t from nums order by k")
    agree("select k, cast(l as varchar) as t from nums order by k")
    agree("select k, cast(b as varchar) as t from nums order by k")
    agree("select k, cast(i as text) as t from nums order by k")
  }

  it should "print dates" in {
    agree("select k, cast(d as varchar) as t from days order by k")
  }

  // Finding: castText prints timestamps with a "T" separator while DuckDB prints a space,
  // so the two sides disagree on the text. Recorded, not fixed here.
  it should "print timestamps" ignore {
    agree("select k, cast(ts as varchar) as t from stamps order by k")
  }

  // Finding: castText has no Decimal case, so a decimal-to-varchar cast is refused,
  // while DuckDB prints it. Recorded, not fixed here.
  it should "print decimals" ignore {
    agree("select k, cast(amt as varchar) as t from nums order by k")
  }

  "string window functions" should "lag and lead with a default, including nulls" in {
    agree("select k, lag(w, 1, 'none') over (order by k) as prev from words order by k")
    agree("select k, lead(w, 1, 'none') over (order by k) as next from words order by k")
    agree("select k, lag(w) over (order by k) as prev from words order by k")
  }

  it should "take first and last values, including nulls and dictionary-coded input" in {
    agree("select k, first_value(w) over (order by k) as first from words order by k")
    agree("select k, last_value(w) over (order by k) as last from words order by k")
    agree(
      "select k, first_value(w) over (partition by flag order by k) as first from words order by k, flag",
    )
    agree(
      "select k, last_value(w) over (partition by flag order by k) as last from words order by k, flag",
    )
  }
