package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1231: `SELECT DISTINCT` on one, two and three columns, and `UNION`, at 1,023, 1,024,
 * 1,025, 4,096 and 140,000 rows, with and without NULLs, over int, long, decimal and text columns,
 * through [[SqlQueryCheck.duckPaths]] against the DuckDB oracle. The lead fixed the past-1,024
 * extra-column bug; this suite pins it. Each size is checked as its own single-table map so the
 * DuckDB oracle loads one table per query. Every ordering is total within a distinct/union result
 * set.
 */
final class TestDifferentialDistinctUnionOver1024_1231
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def make(n: Int, withNulls: Boolean): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        input("i", ColumnKind.Int32, Vector.range(0, n).map(Cell.Int32.apply)),
        input(
          "k",
          ColumnKind.Int32,
          Vector
            .range(0, n)
            .map(i => if (withNulls && i % 17 == 0) Cell.Null else Cell.Int32(i % 7)),
        ),
        input(
          "lg",
          ColumnKind.Int64,
          Vector
            .range(0, n)
            .map(i => if (withNulls && i % 11 == 0) Cell.Null else Cell.Int64(i % 11L)),
        ),
        input(
          "d",
          ColumnKind.Decimal(10, 2),
          Vector
            .range(0, n)
            .map(i =>
              if (withNulls && i % 13 == 0) Cell.Null else Cell.Decimal(10, 2, i * 100L + 7),
            ),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          Vector
            .range(0, n)
            .map(i =>
              if (withNulls && i % 19 == 0) Cell.Null else Cell.Utf8("s" + (i % 5).toString),
            ),
        ),
      ),
      4,
    )

  private val sizes: List[Int] = List(1023, 1024, 1025, 4096, 140000)

  private def duck(sql: String, n: Int, withNulls: Boolean): Unit =
    val _ = duckPaths(sql, Map(s"t$n" -> make(n, withNulls)))

  private def each(sqlFor: Int => String): Unit =
    for (n <- sizes; withNulls <- List(false, true)) duck(sqlFor(n), n, withNulls)

  "distinct on one int column past 1,024 rows" should "match DuckDB" in {
    each(n => s"select distinct k from t$n order by k")
  }

  "distinct on one long column past 1,024 rows" should "match DuckDB" in {
    each(n => s"select distinct lg from t$n order by lg")
  }

  "distinct on one decimal column past 1,024 rows" should "match DuckDB" in {
    each(n => s"select distinct d from t$n order by d")
  }

  "distinct on one text column past 1,024 rows" should "match DuckDB" in {
    each(n => s"select distinct s from t$n order by s")
  }

  "distinct on two and three columns past 1,024 rows" should "match DuckDB" in {
    each(n => s"select distinct k, lg from t$n order by k, lg")
    each(n => s"select distinct k, lg, s from t$n order by k, lg, s")
  }

  "union of a table with itself past 1,024 rows" should "match DuckDB" in {
    each(n => s"select k from t$n union select k from t$n order by k")
    each(n => s"select k, lg from t$n union select k, lg from t$n order by k, lg")
    each(n => s"select d from t$n union select d from t$n order by d")
  }

  "union all of a table with itself past 1,024 rows" should "match DuckDB" in {
    each(n => s"select k from t$n union all select k from t$n order by k")
  }
