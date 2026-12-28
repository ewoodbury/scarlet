package com.ewoodbury.scarlet.execution

import java.time.LocalDate

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `DATE_DIFF` and `DATEDIFF` through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row
 * path, and the DuckDB oracle on the same DATE columns, including nulls and a second date before
 * the first. The result counts part boundaries crossed, not elapsed whole units.
 */
final class TestDateDiff826 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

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
            "d",
            ColumnKind.Date,
            Vector(
              Cell.Date(day("2023-01-15")),
              Cell.Date(day("2024-02-29")),
              Cell.Date(day("2023-12-31")),
              Cell.Date(day("2024-01-01")),
              Cell.Null,
            ),
          ),
          input(
            "e",
            ColumnKind.Date,
            Vector(
              Cell.Date(day("2023-02-15")),
              Cell.Date(day("2024-03-01")),
              Cell.Date(day("2024-01-01")),
              Cell.Date(day("2023-12-31")),
              Cell.Date(day("2023-01-15")),
            ),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables, dates = Set("d", "e"))
    val _ = scarlet

  "date_diff" should "count days from the first date to the second" in {
    agree("select k, date_diff('day', d, e) from w order by k")
    agree("select k, datediff('day', d, e) from w order by k")
  }

  it should "count month boundaries crossed" in {
    agree("select k, date_diff('month', d, e) from w order by k")
    agree("select k, datediff('month', d, e) from w order by k")
  }

  it should "count year boundaries crossed" in {
    agree("select k, date_diff('year', d, e) from w order by k")
    agree("select k, datediff('year', d, e) from w order by k")
  }

  it should "refuse other parts and non-date inputs" in {
    refused("select k, date_diff('hour', d, e) from w", "not supported", tables)
    refused("select k, date_diff('day', k, e) from w", "date_diff of", tables)
    refused("select k, date_diff('day', d, k) from w", "date_diff of", tables)
    refused("select k, date_diff(d, d, e) from w", "not supported", tables)
    refused("select k, date_diff('day', d) from w", "not supported", tables)
  }
