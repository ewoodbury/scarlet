package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1137: comparisons that need an implicit cast. Integer columns compare with double
 * literals, double columns with integer literals, date and timestamp columns with string literals
 * and with date/timestamp literals, and joins and `CASE` do the same. A string literal against an
 * integer, long or double column is refused by name in both engines' terms — DuckDB converts it,
 * Scarlet refuses — as is a date against a timestamp literal and a string column against an
 * integer literal. An invalid date string and a negative numeric string fail at parse time. Every
 * agreeing query runs through [[SqlQueryCheck.agreePaths]] against the DuckDB oracle;
 * date/timestamp mixing against literals is also covered by 1106.
 */
final class TestImplicitCastComparisons1137 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
          "n",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Null,
            Cell.Int32(20),
            Cell.Int32(-5),
            Cell.Int32(0),
            Cell.Int32(100),
            Cell.Int32(20),
          ),
        ),
        input(
          "lng",
          ColumnKind.Int64,
          Vector(
            Cell.Int64(10L),
            Cell.Int64(20L),
            Cell.Null,
            Cell.Int64(30L),
            Cell.Int64(-5L),
            Cell.Int64(0L),
            Cell.Int64(100L),
            Cell.Int64(20L),
          ),
        ),
        input(
          "x",
          ColumnKind.Float64,
          Vector(
            Cell.Float64(1.5),
            Cell.Float64(2.0),
            Cell.Null,
            Cell.Float64(2.5),
            Cell.Float64(-1.5),
            Cell.Float64(0.0),
            Cell.Float64(100.25),
            Cell.Float64(2.0),
          ),
        ),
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
            Cell.Timestamp(micros("2024-01-07 10:00:00")),
            Cell.Timestamp(micros("2024-01-08 10:00:00")),
            Cell.Timestamp(micros("2024-01-07 10:00:00")),
            Cell.Timestamp(micros("2024-02-29 12:00:00")),
            Cell.Null,
            Cell.Timestamp(micros("2023-12-31 23:59:59")),
            Cell.Timestamp(micros("2024-01-15 00:00:00")),
            Cell.Timestamp(micros("2024-02-29 12:00:00")),
          ),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("10"),
            Cell.Utf8("20"),
            Cell.Utf8("abc"),
            Cell.Utf8("20"),
            Cell.Utf8("-5"),
            Cell.Utf8("0"),
            Cell.Utf8("100"),
            Cell.Null,
          ),
        ),
      ),
      2,
    ),
    "other" -> DatasetPlans.ofColumns(
      Vector(
        input("ok", ColumnKind.Int32, Vector(Cell.Int32(20), Cell.Int32(30), Cell.Int32(99))),
        input(
          "od",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("2024-01-07")),
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("2025-01-01")),
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty[Cell]),
        input("n", ColumnKind.Int32, Vector.empty[Cell]),
        input("d", ColumnKind.Date, Vector.empty[Cell]),
      ),
      1,
    ),
  )

  private def agree(sql: String, ks: List[Int]): Unit =
    val _ = agreePaths(sql, ks.map(k => Vector(Cell.Int32(k))), tables)

  private def refuse(sql: String, message: String): Unit =
    refusedAtCollect(sql, message, tables)

  "an integer column" should "compare with double literals" in {
    agree("select k from t where n = 20.0 order by k", List(2, 4, 8))
    agree("select k from t where n > 15.5 order by k", List(2, 4, 7, 8))
    agree("select k from empty where n = 20.0 order by k", List.empty)
  }

  "a double column" should "compare with integer literals" in {
    agree("select k from t where x = 2 order by k", List(2, 8))
    agree("select k from t where x > 2 order by k", List(4, 7))
  }

  "a date column" should "compare with string and date literals" in {
    agree("select k from t where d = '2024-01-07' order by k", List(1, 3))
    agree("select k from t where d < '2024-01-15' order by k", List(1, 2, 3, 6))
    agree("select k from t where d = date '2024-01-07' order by k", List(1, 3))
    agree("select k from empty where d = '2024-01-07' order by k", List.empty)
  }

  "a timestamp column" should "compare with string, date and timestamp literals" in {
    agree("select k from t where ts = '2024-01-07 10:00:00' order by k", List(1, 3))
    agree("select k from t where ts < date '2024-01-15' order by k", List(1, 2, 3, 6))
    agree("select k from t where ts = date '2024-01-07' order by k", List.empty)
    agree("select k from t where ts = timestamp '2024-01-07 10:00:00' order by k", List(1, 3))
  }

  "joins" should "compare keys without an explicit cast" in {
    agree("select t.k from t join other on t.n = other.ok order by t.k", List(2, 4, 8))
    agree("select t.k from t join other on t.d = other.od order by t.k", List(1, 3, 4, 8))
  }

  "a case" should "compare a date with a string literal" in {
    val _ = agreePaths(
      "select k, case when d = '2024-01-07' then 'hit' else 'miss' end from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("hit")),
        Vector(Cell.Int32(2), Cell.Utf8("miss")),
        Vector(Cell.Int32(3), Cell.Utf8("hit")),
        Vector(Cell.Int32(4), Cell.Utf8("miss")),
        Vector(Cell.Int32(5), Cell.Utf8("miss")),
        Vector(Cell.Int32(6), Cell.Utf8("miss")),
        Vector(Cell.Int32(7), Cell.Utf8("miss")),
        Vector(Cell.Int32(8), Cell.Utf8("miss")),
      ),
      tables,
    )
  }

  "a string column" should "compare with a string literal" in {
    agree("select k from t where s = '20' order by k", List(2, 4))
  }

  "a numeric column" should "refuse a string literal" in {
    // DuckDB converts the literal and returns rows for each of these.
    refuse("select k from t where n = '20' order by k", "a string is not supported")
    refuse("select k from t where n <> '20' order by k", "a string is not supported")
    refuse("select k from t where n > '15' order by k", "a string is not supported")
    refuse("select k from t where n = '20.0' order by k", "a string is not supported")
    refuse("select k from t where n = '-5' order by k", "-5 is not a date")
    refuse("select k from t where lng = '30' order by k", "a string is not supported")
    refuse("select k from t where x = '2.0' order by k", "a string is not supported")
    refuse("select k from t where x > '1.5' order by k", "a string is not supported")
    refuse(
      "select k, case when n = '20' then 'twenty' else 'other' end from t order by k",
      "a string is not supported",
    )
  }

  "a date column" should "refuse a timestamp literal" in {
    // DuckDB compares at midnight and returns k = 1, 3 (and 4, 7, 8 for the > form).
    refuse(
      "select k from t where d = timestamp '2024-01-07 00:00:00' order by k",
      "does not apply",
    )
    refuse(
      "select k from t where d > timestamp '2024-01-08 00:00:00' order by k",
      "does not apply",
    )
  }

  "a date column" should "refuse an invalid date string" in {
    // DuckDB also errors on this literal, with a conversion error.
    refuse("select k from t where d = 'not-a-date' order by k", "not-a-date is not a date")
  }

  "a string column" should "refuse an integer literal" in {
    refuse("select k from t where s = 20 order by k", "Utf8 is not supported")
    refuse("select k from t where s > 20 order by k", "Utf8 is not supported")
  }

  "between" should "refuse string bounds" in {
    refuse("select k from t where n between '10' and '30' order by k", "BETWEEN is not supported")
  }
