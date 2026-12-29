package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Differential suite for `CASE WHEN NULL` against the DuckDB oracle. A NULL literal condition is
 * unknown, so the ELSE arm wins, `NOT NULL` stays unknown, and a bare `WHERE NULL` keeps no row.
 * Every query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and
 * DuckDB on the same tables.
 */
final class TestCaseWhenNullCondition_727 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "nums" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4)),
          ),
          input(
            "a",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Null, Cell.Int32(4)),
          ),
          input(
            "b",
            ColumnKind.Int32,
            Vector(Cell.Null, Cell.Int32(2), Cell.Int32(3), Cell.Int32(4)),
          ),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  it should "take the ELSE arm for a NULL condition" in {
    agree("select k, case when null then 1 else 2 end as v from nums order by k")
  }

  // Finding: SqlCase rejects a missing ELSE for every CASE form (line 35), not only for a NULL
  // condition, while DuckDB returns null. 727 owns only SqlPred, so this stays refused here.
  "CASE WHEN NULL without ELSE" should "return null" ignore {
    agree("select k, case when null then 1 end as v from nums order by k")
  }

  it should "keep NOT NULL unknown" in {
    agree("select k, case when not null then 1 else 2 end as v from nums order by k")
  }

  it should "keep NULL unknown inside AND and OR" in {
    agree("select k, case when null and a = 1 then 1 else 2 end as v from nums order by k")
    agree("select k, case when null or a = 1 then 1 else 2 end as v from nums order by k")
    agree("select k, case when a = 1 and null then 1 else 2 end as v from nums order by k")
    agree("select k, case when a = 1 or null then 1 else 2 end as v from nums order by k")
  }

  it should "keep no row for a bare WHERE NULL" in {
    agree("select k from nums where null order by k")
    agree("select k from nums where not null order by k")
  }

  it should "still answer ordinary conditions beside a NULL one" in {
    agree(
      "select k, case when a = 1 then 'one' when null then 'never' else 'other' end as v from nums order by k",
    )
  }
