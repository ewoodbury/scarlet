package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1081: `BETWEEN`, `NOT BETWEEN`, `IN` lists and plain comparisons on DATE and
 * TIMESTAMP columns, at day, month and year boundaries, with NULLs, duplicates and an empty input.
 * Every agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row
 * path, and the DuckDB oracle.
 *
 * Two cross-kind shapes comparing a DATE column with a timestamp literal are pinned: a `BETWEEN`
 * refused by name (`BETWEEN is not supported`) and an equality that still errors instead of
 * coercing the date to midnight. DuckDB expected rows for both are recorded in the assignment's
 * `## Results`.
 */
final class TestBetweenInDates1081 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = java.time.LocalDate.parse(text).toEpochDay.toInt

  private def micros(text: String): Long =
    val value = java.time.LocalDateTime.parse(text.replace(" ", "T"))
    value.toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000L + value.getNano / 1000L

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12).map(Cell.Int32.apply),
        ),
        input(
          "d",
          ColumnKind.Date,
          Vector(
            Cell.Date(day("1969-12-31")),
            Cell.Date(day("1970-01-01")),
            Cell.Date(day("2023-12-31")),
            Cell.Date(day("2024-01-01")),
            Cell.Date(day("2024-02-29")),
            Cell.Date(day("2024-03-01")),
            Cell.Date(day("2024-01-01")),
            Cell.Null,
            Cell.Date(day("2025-01-01")),
            Cell.Date(day("2024-02-28")),
            Cell.Date(day("2023-02-28")),
            Cell.Date(day("2024-02-29")),
          ),
        ),
        input(
          "ts",
          ColumnKind.Timestamp,
          Vector(
            Cell.Timestamp(micros("1969-12-31 23:59:59")),
            Cell.Timestamp(micros("1970-01-01 00:00:00")),
            Cell.Timestamp(micros("2024-01-01 00:00:00")),
            Cell.Timestamp(micros("2024-01-01 00:00:01")),
            Cell.Timestamp(micros("2024-02-29 12:00:00")),
            Cell.Timestamp(micros("2024-03-01 00:00:00")),
            Cell.Timestamp(micros("2024-01-01 00:00:00")),
            Cell.Null,
            Cell.Timestamp(micros("2025-01-01 00:00:00")),
            Cell.Timestamp(micros("2024-02-29 23:59:59.999999")),
            Cell.Timestamp(micros("2023-02-28 23:59:59")),
            Cell.Timestamp(micros("2024-02-29 12:00:00")),
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("d", ColumnKind.Date, Vector.empty),
        input("ts", ColumnKind.Timestamp, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "BETWEEN on a DATE" should "include both bounds, at year and leap-day boundaries" in {
    agree("select k from t where d between '2024-01-01' and '2024-02-29' order by k")
    agree("select k from t where d between '2023-12-31' and '2024-01-01' order by k")
    agree("select k from t where d between '1970-01-01' and '1970-01-01' order by k")
    agree("select k from t where d between '1969-12-31' and '1969-12-31' order by k")
    agree("select k from t where d between '2024-02-28' and '2024-02-29' order by k")
    agree("select k from t where d between date '2024-01-01' and date '2024-02-29' order by k")
  }

  "BETWEEN with an inverted range" should "return no rows" in {
    agree("select k from t where d between '2024-03-01' and '2024-01-01' order by k")
  }

  "NOT BETWEEN on a DATE" should "keep the rows outside, NULLs unknown" in {
    agree("select k from t where d not between '2024-01-01' and '2024-02-29' order by k")
  }

  "BETWEEN with a NULL bound" should "return no rows" in {
    agree("select k from t where d between '2024-01-01' and null order by k")
    agree("select k from t where d between null and '2024-02-29' order by k")
  }

  "IN on a DATE" should "match the listed days, duplicates included" in {
    agree("select k from t where d in ('2024-01-01', '2024-02-29') order by k")
    agree("select k from t where d in ('2024-01-01', '2024-02-29', '2024-01-01') order by k")
    agree("select k from t where d in ('2024-02-29', '2024-02-28') order by k")
  }

  "NOT IN on a DATE" should "keep the non-listed non-null rows" in {
    agree("select k from t where d not in ('2024-01-01', '2024-02-29') order by k")
  }

  "IN on a DATE with a NULL member" should "keep the listed rows and the unknowns out" in {
    agree("select k from t where d in (null, '2024-01-01') order by k")
    agree("select k from t where d in () order by k")
  }

  "comparisons on a DATE" should "respect the bound and the leap day" in {
    agree("select k from t where d = '2024-01-01' order by k")
    agree("select k from t where d >= '2024-02-29' order by k")
    agree("select k from t where d < '1970-01-01' order by k")
  }

  "BETWEEN on a TIMESTAMP" should "include both bounds, to the microsecond" in {
    agree(
      "select k from t where ts between '2024-01-01 00:00:00' and '2024-02-29 23:59:59.999999' order by k",
    )
    agree(
      "select k from t where ts between '2024-02-29 12:00:00' and '2024-02-29 12:00:00' order by k",
    )
  }

  "NOT BETWEEN on a TIMESTAMP" should "keep the rows outside, NULLs unknown" in {
    agree(
      "select k from t where ts not between '2024-01-01 00:00:00' and '2024-02-29 23:59:59.999999' order by k",
    )
  }

  "IN on a TIMESTAMP" should "match the listed instants, duplicates included" in {
    agree("select k from t where ts in ('2024-01-01 00:00:00', '2024-02-29 12:00:00') order by k")
    agree(
      "select k from t where ts not in ('2024-01-01 00:00:00', '2024-02-29 12:00:00') order by k",
    )
  }

  "BETWEEN on a TIMESTAMP with date bounds" should "treat a date bound as midnight" in {
    agree("select k from t where ts between '2024-01-01' and '2024-02-29' order by k")
    agree("select k from t where ts between date '2024-01-01' and date '2024-02-29' order by k")
    agree("select k from t where ts between '2024-01-01 00:00:00' and '2024-02-29' order by k")
  }

  "comparisons on a TIMESTAMP" should "respect date and timestamp bounds" in {
    agree("select k from t where ts > '2024-02-29' order by k")
    agree("select k from t where ts < '2024-01-01 00:00:00' order by k")
    agree("select k from t where ts >= '2024-02-29 12:00:00' order by k")
  }

  "BETWEEN and IN over an empty input" should "return no rows" in {
    agree("select k from empty where d between '2024-01-01' and '2024-02-29' order by k")
    agree("select k from empty where ts in ('2024-01-01 00:00:00') order by k")
  }

  "BETWEEN on a DATE with timestamp bounds" should "be refused by name" in {
    // DuckDB returns (4, 5, 7, 10, 12): the date coerced to midnight, inside the bounds.
    refused(
      "select k from t where d between '2024-01-01 00:00:00' and '2024-02-29 23:59:59' order by k",
      "BETWEEN is not supported",
      tables,
    )
  }

  "equality between a DATE and a timestamp literal" should "still error, pending DuckDB parity" in {
    // DuckDB returns (4, 7): the date coerced to midnight. Scarlet throws
    // IllegalArgumentException: Compare(Eq,1,3) does not apply to [Int32,Date,Timestamp,Int64].
    intercept[IllegalArgumentException] {
      Sql.run("select k from t where d = '2024-01-01 00:00:00' order by k", tables) match
        case QueryResult.Rows(result) => val _ = result.collect()
        case _ => fail("expected rows")
    }
  }
