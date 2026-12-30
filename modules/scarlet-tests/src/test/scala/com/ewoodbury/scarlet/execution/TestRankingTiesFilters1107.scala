package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1107: `ROW_NUMBER`, `RANK` and `DENSE_RANK` over partitions with tied and NULL order
 * keys, filtered on the rank in an outer query (top-N per group), with deterministic tie-breakers.
 * Every agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row
 * path, and the DuckDB oracle.
 *
 * A window with an empty `OVER ()` is pinned as a refusal for `rank` and `dense_rank` (DuckDB
 * numbers every row `1`); `row_number` over `()` agrees with DuckDB and numbers `1, 2, 3, ...`.
 */
final class TestRankingTiesFilters1107 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
          "g",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(1),
            Cell.Int32(1),
            Cell.Int32(1),
            Cell.Int32(1),
            Cell.Int32(2),
            Cell.Int32(2),
            Cell.Int32(2),
            Cell.Int32(3),
            Cell.Null,
            Cell.Null,
            Cell.Int32(1),
            Cell.Int32(2),
          ),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Int32(20),
            Cell.Int32(30),
            Cell.Int32(5),
            Cell.Int32(15),
            Cell.Int32(15),
            Cell.Null,
            Cell.Int32(7),
            Cell.Int32(7),
            Cell.Int32(20),
            Cell.Int32(15),
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("g", ColumnKind.Int32, Vector.empty),
        input("v", ColumnKind.Int32, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "`row_number` over a partition" should "break ties with the tie-breaker column" in {
    agree(
      "select k, g, v, row_number() over (partition by g order by v desc, k) as rn from t order by g, rn",
    )
    agree(
      "select k, g, v, row_number() over (partition by g order by v asc, k) as rn from t order by g, rn",
    )
    agree(
      "select k, g, v, row_number() over (partition by g order by v desc nulls last, k) as rn from t order by g, rn",
    )
  }

  "`row_number` without a partition" should "number the whole input" in {
    agree("select k, g, v, row_number() over (order by v desc, k) as rn from t order by rn")
  }

  "`rank` and `dense_rank` over a partition" should "share ties and skip, or not, the gap" in {
    agree(
      "select k, g, v, rank() over (partition by g order by v desc) as r from t order by g, r, k",
    )
    agree(
      "select k, g, v, dense_rank() over (partition by g order by v desc) as r from t order by g, r, k",
    )
    agree(
      "select k, g, v, rank() over (partition by g order by v desc, k) as r from t order by g, r, k",
    )
    agree(
      "select k, g, v, dense_rank() over (partition by g order by v desc) as r, rank() over (partition by g order by v desc) as q from t order by g, r, k",
    )
  }

  "`row_number` without a tie-breaker" should "still agree with DuckDB" in {
    agree(
      "select k, g, v, row_number() over (partition by g order by v desc) as rn from t order by g, rn, k",
    )
  }

  "top-N per group in an outer query" should "keep only the first ranks" in {
    agree(
      "select * from (select k, g, v, row_number() over (partition by g order by v desc, k) as rn from t) s where rn <= 2 order by g, rn",
    )
    agree(
      "select * from (select k, g, v, rank() over (partition by g order by v desc) as r from t) s where r = 1 order by g, k",
    )
    agree(
      "select * from (select k, g, v, dense_rank() over (partition by g order by v desc) as r from t) s where r <= 2 order by g, k",
    )
    agree(
      "select * from (select k, g, v, row_number() over (partition by g order by v desc, k) as rn from t) s where rn = 1 order by g",
    )
  }

  "a window over an empty input" should "return no rows" in {
    agree(
      "select k, g, v, row_number() over (partition by g order by v desc, k) as rn from empty order by k",
    )
  }

  "a window with an empty `OVER ()`" should "number the whole input for `row_number`" in {
    agree("select k, g, v, row_number() over () as rn from t order by k")
  }

  "`rank` and `dense_rank` with an empty `OVER ()`" should "be refused by name" in {
    // DuckDB returns rank and dense_rank of 1 for every row.
    refused(
      "select k, g, v, rank() over () as r from t order by k",
      "a window function is not supported",
      tables,
    )
    refused(
      "select k, g, v, dense_rank() over () as r from t order by k",
      "a window function is not supported",
      tables,
    )
  }
