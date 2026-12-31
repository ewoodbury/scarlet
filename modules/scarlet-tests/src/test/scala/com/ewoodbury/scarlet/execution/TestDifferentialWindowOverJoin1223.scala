package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1223: `row_number`, `rank`, `sum` and `lag` windows partitioned and ordered by
 * columns from both sides of inner and left joins, including NULLs produced by the left join and
 * ties, through [[SqlQueryCheck.agreePaths]] against the DuckDB oracle. Single-table windows are
 * covered by 699; this suite is the join case.
 */
final class TestDifferentialWindowOverJoin1223
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(1),
            Cell.Int32(2),
            Cell.Int32(3),
            Cell.Int32(4),
            Cell.Int32(1),
            Cell.Null,
          ),
        ),
        input(
          "av",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Int32(10),
            Cell.Int32(40),
            Cell.Int32(30),
            Cell.Int32(50),
          ),
        ),
        input(
          "ag",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("x"),
            Cell.Utf8("y"),
            Cell.Utf8("x"),
            Cell.Utf8("y"),
            Cell.Utf8("x"),
            Cell.Utf8("z"),
          ),
        ),
      ),
      2,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(2), Cell.Int32(99)),
        ),
        input(
          "bv",
          ColumnKind.Int32,
          Vector(Cell.Int32(100), Cell.Int32(200), Cell.Int32(150), Cell.Int32(999)),
        ),
        input(
          "bg",
          ColumnKind.Utf8,
          Vector(Cell.Utf8("p"), Cell.Utf8("q"), Cell.Utf8("p"), Cell.Utf8("r")),
        ),
      ),
      2,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, rows, tables)

  "row_number over an inner join" should "match DuckDB" in {
    agree(
      "select a.k, b.k, b.bv, row_number() over (partition by a.k order by b.bv, a.av) as rn from a join b on a.k = b.k order by a.k, b.bv, a.av",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(100), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(100), Cell.Int64(2L)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(200), Cell.Int64(3L)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(200), Cell.Int64(4L)),
        Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(150), Cell.Int64(1L)),
      ),
    )
  }

  "rank and sum over an inner join" should "match DuckDB" in {
    agree(
      "select a.k, a.av, b.bv, rank() over (order by a.av, b.bv) as r from a join b on a.k = b.k order by a.av, b.bv, a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(150), Cell.Int64(3L)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(100), Cell.Int64(4L)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(200), Cell.Int64(5L)),
      ),
    )
    agree(
      "select a.k, a.av, b.bv, sum(b.bv) over (partition by a.k) as tot from a join b on a.k = b.k order by a.k, b.bv, a.av",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100), Cell.Int64(600L)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(100), Cell.Int64(600L)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200), Cell.Int64(600L)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(200), Cell.Int64(600L)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(150), Cell.Int64(150L)),
      ),
    )
  }

  "lag over an inner join" should "match DuckDB" in {
    agree(
      "select a.k, a.av, b.bv, lag(a.av) over (partition by b.bg order by a.k, a.av) as prev from a join b on a.k = b.k order by a.k, a.av, b.bv",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(100), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(200), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(150), Cell.Int32(30)),
      ),
    )
  }

  "windows over a left join" should "match DuckDB, including NULL right sides" in {
    agree(
      "select a.k, b.k, b.bv, row_number() over (partition by a.k order by b.bv, a.av) as rn from a left join b on a.k = b.k order by a.k, b.bv, a.av",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(100), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(100), Cell.Int64(2L)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(200), Cell.Int64(3L)),
        Vector(Cell.Int32(1), Cell.Int32(1), Cell.Int32(200), Cell.Int64(4L)),
        Vector(Cell.Int32(2), Cell.Int32(2), Cell.Int32(150), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null, Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Int64(1L)),
      ),
    )
    agree(
      "select a.k, a.av, b.bv, sum(b.bv) over (partition by a.k) as tot from a left join b on a.k = b.k order by a.k, b.bv, a.av",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100), Cell.Int64(600L)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(100), Cell.Int64(600L)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200), Cell.Int64(600L)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(200), Cell.Int64(600L)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(150), Cell.Int64(150L)),
        Vector(Cell.Int32(3), Cell.Int32(10), Cell.Null, Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Int32(50), Cell.Null, Cell.Null),
      ),
    )
    agree(
      "select a.k, a.av, b.bv, rank() over (order by b.bv, a.av) as r from a left join b on a.k = b.k order by b.bv, a.av, a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(100), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(150), Cell.Int64(3L)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200), Cell.Int64(4L)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(200), Cell.Int64(5L)),
        Vector(Cell.Int32(3), Cell.Int32(10), Cell.Null, Cell.Int64(6L)),
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Null, Cell.Int64(7L)),
        Vector(Cell.Null, Cell.Int32(50), Cell.Null, Cell.Int64(8L)),
      ),
    )
    agree(
      "select a.k, a.av, b.bv, lag(b.bv) over (partition by a.ag order by a.k, a.av) as prev from a left join b on a.k = b.k order by a.k, a.av, b.bv",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(100), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(30), Cell.Int32(200), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(150), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(10), Cell.Null, Cell.Int32(100)),
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Null, Cell.Int32(150)),
        Vector(Cell.Null, Cell.Int32(50), Cell.Null, Cell.Null),
      ),
    )
  }
