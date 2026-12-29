package com.ewoodbury.scarlet.execution

import java.time.{LocalDate, LocalDateTime}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * `GREATEST`/`LEAST` over text, date, and timestamp arguments through [[SqlQueryCheck.duckPaths]]:
 * optimize on and off, the row path, and the DuckDB oracle on the same tables, including nulls and
 * a mixed date/timestamp pair (DuckDB promotes the date).
 */
final class TestGreatestLeastTextDate884 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def micros(text: String): Long =
    LocalDateTime.parse(text).toInstant(java.time.ZoneOffset.UTC).toEpochMilli * 1000L

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] =
    Map(
      "w" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4)),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(Cell.Utf8("apple"), Cell.Utf8("banana"), Cell.Null, Cell.Utf8("cherry")),
          ),
          input(
            "d",
            ColumnKind.Date,
            Vector(
              Cell.Date(day("2023-01-15")),
              Cell.Date(day("2024-02-29")),
              Cell.Null,
              Cell.Date(day("2023-12-31")),
            ),
          ),
          input(
            "e",
            ColumnKind.Date,
            Vector(
              Cell.Date(day("2023-02-15")),
              Cell.Date(day("2024-03-01")),
              Cell.Date(day("2024-01-01")),
              Cell.Null,
            ),
          ),
          input(
            "t",
            ColumnKind.Timestamp,
            Vector(
              Cell.Timestamp(micros("2023-01-15T10:30:00")),
              Cell.Timestamp(micros("2024-02-29T23:59:59")),
              Cell.Null,
              Cell.Timestamp(micros("2023-12-31T00:00:00")),
            ),
          ),
          input(
            "u",
            ColumnKind.Timestamp,
            Vector(
              Cell.Timestamp(micros("2023-01-15T10:30:01")),
              Cell.Timestamp(micros("2024-03-01T00:00:00")),
              Cell.Timestamp(micros("2024-01-01T12:00:00")),
              Cell.Null,
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables, dates = Set("d", "e"))
    val _ = scarlet

  "greatest and least" should "order text, skipping a null argument" in {
    agree("select k, greatest(s, 'banana'), least(s, 'banana') from w order by k")
    agree("select k, greatest(s, 'x', 'y') from w order by k")
  }

  it should "order dates, skipping a null argument" in {
    // DuckConformance reads DATE results back as Int32 epoch days, so duckPaths cannot
    // compare Date-typed outputs; pin the expected rows over all paths instead.
    val (scarlet, _) = samePaths("select k, greatest(d, e), least(d, e) from w order by k", tables)
    scarlet shouldBe List(
      Vector(Cell.Int32(1), Cell.Date(day("2023-02-15")), Cell.Date(day("2023-01-15"))),
      Vector(Cell.Int32(2), Cell.Date(day("2024-03-01")), Cell.Date(day("2024-02-29"))),
      Vector(Cell.Int32(3), Cell.Date(day("2024-01-01")), Cell.Date(day("2024-01-01"))),
      Vector(Cell.Int32(4), Cell.Date(day("2023-12-31")), Cell.Date(day("2023-12-31"))),
    )
  }

  it should "order timestamps, skipping a null argument" in {
    agree("select k, greatest(t, u), least(t, u) from w order by k")
  }

  it should "promote a date beside a timestamp, as DuckDB does" in {
    agree("select k, greatest(d, t), least(d, t) from w order by k")
  }
