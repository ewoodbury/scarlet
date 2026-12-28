package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Differential tests for `CASE` without `ELSE` against DuckDB through [[SqlQueryCheck.duckPaths]]:
 * optimize on and off, the row path, and DuckDB on the same tables. A non-matching row yields
 * NULL, typed by the common kind of the THEN arms.
 */
final class TestCaseWithoutElse_754 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val g: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "id",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3), Cell.Int32(4), Cell.Null),
          ),
          input(
            "i",
            ColumnKind.Int32,
            Vector(Cell.Int32(10), Cell.Null, Cell.Int32(-5), Cell.Int32(20), Cell.Int32(30)),
          ),
          input(
            "a",
            ColumnKind.Decimal(10, 2),
            Vector(
              Cell.Decimal(10, 2, 150L),
              Cell.Null,
              Cell.Decimal(10, 2, 250L),
              Cell.Decimal(10, 2, 50L),
              Cell.Null,
            ),
          ),
          input(
            "s",
            ColumnKind.Utf8,
            Vector(Cell.Utf8("x"), Cell.Utf8("y"), Cell.Null, Cell.Utf8("x"), Cell.Utf8("z")),
          ),
        ),
        2,
      ),
    )

  private val empty: Map[String, Dataset[Row]] =
    Map(
      "g" -> DatasetPlans.ofColumns(
        Vector(
          input("id", ColumnKind.Int32, Vector.empty),
          input("i", ColumnKind.Int32, Vector.empty),
          input("a", ColumnKind.Decimal(10, 2), Vector.empty),
          input("s", ColumnKind.Utf8, Vector.empty),
        ),
        2,
      ),
    )

  "a searched CASE without ELSE" should "yield NULL when no arm matches" in {
    duckPaths(
      "select id, case when i > 15 then i when i > 0 then i end as r from g order by id, r",
      g,
    )
  }

  it should "take the first matching arm" in {
    duckPaths(
      "select id, case when i is not null then 'hit' when id = 2 then 'two' end as r from g order by id",
      g,
    )
  }

  "a simple CASE without ELSE" should "yield NULL when no WHEN value matches" in {
    duckPaths(
      "select id, case s when 'x' then 1 when 'y' then 2 end as r from g order by id",
      g,
    )
  }

  it should "treat a NULL switch as no match" in {
    duckPaths(
      "select id, case s when null then 9 when 'x' then 1 end as r from g order by id",
      g,
    )
  }

  "CASE without ELSE" should "align an int arm beside a decimal arm" in {
    duckPaths(
      "select id, case when id = 1 then 5 when id = 3 then a end as r from g order by id",
      g,
    )
  }

  it should "nest without ELSE" in {
    duckPaths(
      "select id, case when i > 15 then case when i > 25 then 'big' end end as r from g order by id",
      g,
    )
  }

  it should "work inside COALESCE" in {
    duckPaths(
      "select id, coalesce(case when i > 15 then i end, -1) as r from g order by id",
      g,
    )
  }

  it should "work in WHERE" in {
    duckPaths(
      "select id, i from g where case when i > 15 then 1 end = 1 order by id",
      g,
    )
  }

  it should "work inside SUM" in {
    duckPaths(
      "select id, sum(case when i > 15 then i end) as r from g group by id order by id",
      g,
    )
  }

  it should "order by the CASE result" in {
    duckPaths(
      "select id, case when i > 15 then i end as r from g order by r desc, id",
      g,
    )
  }

  it should "yield NULL when every THEN arm is NULL" in {
    // Finding: with no present arm there is no common kind to type the NULL, so
    // SqlCase.alignAll refuses (the same refusal applies with an ELSE of NULL).
    pending
  }

  it should "return no rows over empty input" in {
    duckPaths(
      "select id, case when i > 15 then i end as r from g order by id",
      empty,
    )
  }
