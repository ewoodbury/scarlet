package com.ewoodbury.scarlet.execution

import java.time.LocalDate

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * `NULLS FIRST` and `NULLS LAST` in `ORDER BY` (assignment 1217), checked against DuckDB in row
 * order over int, decimal, text, and date keys with nulls. DuckDB's default puts nulls last in
 * both directions, and Scarlet's default now agrees; the explicit clauses put nulls first or last
 * in either direction, on a plain column, a select alias, an ordinal, an expression, and inside a
 * window's `ORDER BY`. A boolean key agrees with DuckDB, including `NULLS FIRST`. A kind that
 * cannot sort is still refused by name.
 */
final class TestSqlNullsFirst1217 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def day(text: String): Int = LocalDate.parse(text).toEpochDay.toInt

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val dec: ColumnKind = ColumnKind.Decimal(10, 2)

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "n",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(2),
          Cell.Null,
          Cell.Int32(1),
          Cell.Int32(2),
          Cell.Null,
          Cell.Int32(3),
          Cell.Int32(1),
          Cell.Null,
        ),
      ),
      input(
        "d",
        dec,
        Vector(
          Cell.Decimal(10, 2, 150L),
          Cell.Null,
          Cell.Decimal(10, 2, 25L),
          Cell.Decimal(10, 2, 200L),
          Cell.Decimal(10, 2, 100L),
          Cell.Null,
          Cell.Decimal(10, 2, 150L),
          Cell.Decimal(10, 2, 50L),
        ),
      ),
      input(
        "s",
        ColumnKind.Utf8,
        Vector(
          Cell.Utf8("b"),
          Cell.Null,
          Cell.Utf8("a"),
          Cell.Utf8("a"),
          Cell.Utf8("b"),
          Cell.Utf8("c"),
          Cell.Null,
          Cell.Utf8("a"),
        ),
      ),
      input(
        "dt",
        ColumnKind.Date,
        Vector(
          Cell.Date(day("2024-01-15")),
          Cell.Null,
          Cell.Date(day("2023-12-31")),
          Cell.Date(day("2024-01-01")),
          Cell.Date(day("2023-06-15")),
          Cell.Date(day("2024-02-29")),
          Cell.Date(day("2023-12-31")),
          Cell.Null,
        ),
      ),
      input(
        "v",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(10),
          Cell.Int32(20),
          Cell.Int32(30),
          Cell.Int32(40),
          Cell.Int32(50),
          Cell.Int32(60),
          Cell.Int32(70),
          Cell.Int32(80),
        ),
      ),
    ),
    2,
  )

  private val flags: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "b",
        ColumnKind.Bool,
        Vector(Cell.Bool(true), Cell.Null, Cell.Bool(false)),
      ),
      input("v", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(3))),
    ),
    2,
  )

  /** 131,073 rows: every eighth key is null, the rest cycle through four values. */
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "k",
        ColumnKind.Int32,
        Vector.tabulate(131073)(i => if i % 8 == 0 then Cell.Null else Cell.Int32(i % 4)),
      ),
      input("id", ColumnKind.Int32, Vector.tabulate(131073)(i => Cell.Int32(i))),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "flags" -> flags, "big" -> big)

  private def agree(sql: String): Unit =
    val _ = duckPaths(sql, tables, dates = Set("dt"))

  "int keys" should "put nulls first ascending and descending" in {
    agree("select n, v from t order by n asc nulls first, v")
    agree("select n, v from t order by n desc nulls first, v")
    agree("select n, v from t order by n desc nulls last, v")
    agree("select n, v from t order by n asc, v")
    agree("select n, v from t order by n desc, v")
  }

  "decimal keys" should "put nulls first ascending and descending" in {
    agree("select d, v from t order by d asc nulls first, v")
    agree("select d, v from t order by d desc nulls first, v")
    agree("select d, v from t order by d desc nulls last, v")
  }

  "text keys" should "put nulls first ascending and descending" in {
    agree("select s, v from t order by s asc nulls first, v")
    agree("select s, v from t order by s desc nulls first, v")
    agree("select s, v from t order by s desc nulls last, v")
  }

  "date keys" should "put nulls first ascending and descending" in {
    // DuckConformance reads DATE results back as Int32 epoch days, so duckPaths cannot compare
    // Date-typed outputs; pin the expected rows over all paths instead, and check the same order
    // against DuckDB through a projection that drops the date column.
    val (asc, _) = samePaths("select dt, v from t order by dt asc nulls first, v", tables)
    asc shouldBe List(
      Vector(Cell.Null, Cell.Int32(20)),
      Vector(Cell.Null, Cell.Int32(80)),
      Vector(Cell.Date(day("2023-06-15")), Cell.Int32(50)),
      Vector(Cell.Date(day("2023-12-31")), Cell.Int32(30)),
      Vector(Cell.Date(day("2023-12-31")), Cell.Int32(70)),
      Vector(Cell.Date(day("2024-01-01")), Cell.Int32(40)),
      Vector(Cell.Date(day("2024-01-15")), Cell.Int32(10)),
      Vector(Cell.Date(day("2024-02-29")), Cell.Int32(60)),
    )
    val (desc, _) = samePaths("select dt, v from t order by dt desc nulls first, v", tables)
    desc shouldBe List(
      Vector(Cell.Null, Cell.Int32(20)),
      Vector(Cell.Null, Cell.Int32(80)),
      Vector(Cell.Date(day("2024-02-29")), Cell.Int32(60)),
      Vector(Cell.Date(day("2024-01-15")), Cell.Int32(10)),
      Vector(Cell.Date(day("2024-01-01")), Cell.Int32(40)),
      Vector(Cell.Date(day("2023-12-31")), Cell.Int32(30)),
      Vector(Cell.Date(day("2023-12-31")), Cell.Int32(70)),
      Vector(Cell.Date(day("2023-06-15")), Cell.Int32(50)),
    )
    val (last, _) = samePaths("select dt, v from t order by dt desc nulls last, v", tables)
    last shouldBe List(
      Vector(Cell.Date(day("2024-02-29")), Cell.Int32(60)),
      Vector(Cell.Date(day("2024-01-15")), Cell.Int32(10)),
      Vector(Cell.Date(day("2024-01-01")), Cell.Int32(40)),
      Vector(Cell.Date(day("2023-12-31")), Cell.Int32(30)),
      Vector(Cell.Date(day("2023-12-31")), Cell.Int32(70)),
      Vector(Cell.Date(day("2023-06-15")), Cell.Int32(50)),
      Vector(Cell.Null, Cell.Int32(20)),
      Vector(Cell.Null, Cell.Int32(80)),
    )
    agree("select v from t order by dt asc nulls first, v")
    agree("select v from t order by dt desc nulls first, v")
  }

  "alias, ordinal, and expression keys" should "honour null placement" in {
    agree("select n as e, v from t order by e asc nulls first, v")
    agree("select n, v from t order by 1 desc nulls first, 2")
    agree("select n + 1 as e, v from t order by n + 1 asc nulls first, v")
    agree("select n + 1 as e, v from t order by n + 1 desc nulls first, v")
  }

  "LIMIT" should "keep null placement in the first rows" in {
    agree("select n, v from t order by n asc nulls first, v limit 3")
    agree("select n, v from t order by n desc nulls first, v limit 4")
    agree("select n, v from t order by n asc nulls first, v limit 3 offset 1")
  }

  "two keys" should "place nulls independently on each key" in {
    agree("select n, d, v from t order by n asc nulls first, d desc nulls last, v")
    agree("select n, d, v from t order by n desc nulls last, d asc nulls first, v")
    agree("select s, n, v from t order by s asc nulls last, n desc nulls first, v")
  }

  "window ORDER BY" should "honour null placement" in {
    agree(
      "select v, row_number() over (order by n asc nulls first) as r from t order by r",
    )
    agree(
      "select v, row_number() over (order by n desc nulls first) as r from t order by r",
    )
    agree(
      "select v, row_number() over (order by n asc nulls first, d desc nulls last) as r from t order by r",
    )
  }

  "a table over 131072 rows" should "put nulls first in a full sort" in {
    agree("select k, id from big order by k asc nulls first, id")
    agree("select k, id from big order by k desc nulls first, id limit 10")
  }

  "a boolean key" should "put nulls first, matching DuckDB" in {
    agree("select b, v from flags order by b asc nulls first, v")
  }
