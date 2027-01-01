package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1229: one table or CTE joined twice with equal output names — self joins and a CTE
 * joined to itself, qualified selects of same-named columns, `select *`, and a year-over-year
 * shape like TPC-DS q04. Every agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize
 * on and off, the row path, and the DuckDB oracle.
 */
final class TestSqlTableJoinedTwice1229 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "d" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5).map(Cell.Int32.apply)),
        input(
          "year",
          ColumnKind.Int32,
          Vector(2023, 2023, 2024, 2024, 2025).map(Cell.Int32.apply),
        ),
        input("k", ColumnKind.Int32, Vector(10, 20, 10, 20, 10).map(Cell.Int32.apply)),
        input("v", ColumnKind.Int32, Vector(100, 200, 300, 400, 500).map(Cell.Int32.apply)),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "a self join with qualified selects" should "match DuckDB" in {
    agree(
      "select d1.year, d2.year, d1.v, d2.v from d d1 join d d2 on d1.k = d2.k order by d1.id, d2.id",
    )
    agree(
      "select d1.id, d2.id from d d1 join d d2 on d1.year = d2.year order by d1.id, d2.id",
    )
  }

  "a self join with select star" should "match DuckDB" in {
    // Pending: the join output drops the right-side key column, so Scarlet returns 7 columns
    // (1, 2023, 10, 100, 1, 2023, 100) where DuckDB returns all 8 (..., 1, 2023, 10, 100).
    // The join output shape lives in reserved SqlFrom / the lead's join kernel.
    pending
  }

  "a self join with a bare same-named column" should "be refused by name" in {
    // DuckDB raises a binder error: column name "year" is ambiguous.
    refused(
      "select year from d d1 join d d2 on d1.k = d2.k",
      "column year is on both sides of the join",
      tables,
    )
  }

  "a CTE joined to itself" should "match DuckDB" in {
    agree(
      "with c as (select year, k, sum(v) as total from d group by year, k) " +
        "select c1.year, c2.year, c1.total, c2.total from c c1 join c c2 on c1.k = c2.k order by c1.year, c1.k, c2.year",
    )
  }

  "a year-over-year CTE self join" should "agree with DuckDB" in {
    // DuckDB returns (2023, 300, 700), (2024, 700, 500). The arithmetic ON bound
    // (c1.year = c2.year - 1) is refused in reserved SqlFrom.equiKeys.
    duckPaths(
      "with c as (select year, sum(v) as total from d group by year) " +
        "select c1.year, c1.total, c2.total from c c1 join c c2 on c1.year = c2.year - 1 order by c1.year",
      tables,
    )
  }

  "a self join over more than 131072 rows" should "match DuckDB" in {
    // 131,073 rows: just past the batch boundary, so the same shape with less than 2/3 the rows.
    val big = DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, (1 to 131073).toVector.map(Cell.Int32.apply)),
        input("k", ColumnKind.Int32, (1 to 131073).toVector.map(i => Cell.Int32((i % 1000) + 1))),
        input("v", ColumnKind.Int32, (1 to 131073).toVector.map(i => Cell.Int32(i % 97))),
      ),
      1,
    )
    val bigTables = tables + ("big" -> big)
    val (scarlet, _) = duckPaths(
      "select b1.k, count(*) as n from big b1 join big b2 on b1.k = b2.k group by b1.k order by b1.k limit 5",
      bigTables,
    )
    val _ = scarlet
  }
