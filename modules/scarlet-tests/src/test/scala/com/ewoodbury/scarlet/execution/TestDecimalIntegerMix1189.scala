package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1189: decimal columns mixed with int and long columns and literals in `+ - * /`,
 * comparisons, `SUM`, `AVG`, `MIN`, `MAX`, `CASE` and `COALESCE`, with NULLs, through
 * [[SqlQueryCheck.agreePaths]] against the DuckDB oracle. Values agree; Scarlet widens the decimal
 * precision (e.g. `Decimal(13, 2)` against DuckDB's trimmed `Decimal(4, 2)`) and divides as
 * decimals against DuckDB's doubles, pinned with `samePaths`. `COALESCE` of a decimal column with
 * a decimal literal is refused by name, and division by a zero divisor errors by name. Decimal
 * casts and mixed-numeric `CASE`/`COALESCE` are covered by 696, 839 and 878.
 */
final class TestDecimalIntegerMix1189 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8).map(Cell.Int32.apply)),
        input(
          "dec",
          ColumnKind.Decimal(9, 2),
          Vector(
            Cell.Decimal(9, 2, 123L),
            Cell.Decimal(9, 2, -456L),
            Cell.Null,
            Cell.Decimal(9, 2, 100L),
            Cell.Decimal(9, 2, 0L),
            Cell.Decimal(9, 2, 250L),
            Cell.Decimal(9, 2, 999L),
            Cell.Decimal(9, 2, 100L),
          ),
        ),
        input(
          "n",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Null,
            Cell.Int32(20),
            Cell.Int32(-5),
            Cell.Int32(0),
            Cell.Int32(100),
            Cell.Int32(20),
          ),
        ),
        input(
          "big",
          ColumnKind.Int64,
          Vector(
            Cell.Int64(1000L),
            Cell.Int64(2000L),
            Cell.Null,
            Cell.Int64(2000L),
            Cell.Int64(-50L),
            Cell.Int64(0L),
            Cell.Int64(99999L),
            Cell.Int64(2000L),
          ),
        ),
        input(
          "g",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("a"),
            Cell.Utf8("b"),
            Cell.Utf8("a"),
            Cell.Utf8("b"),
            Cell.Utf8("c"),
            Cell.Utf8("a"),
            Cell.Utf8("b"),
            Cell.Utf8("c"),
          ),
        ),
      ),
      2,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty[Cell]),
        input("dec", ColumnKind.Decimal(9, 2), Vector.empty[Cell]),
        input("n", ColumnKind.Int32, Vector.empty[Cell]),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, rows, tables)

  // DuckDB trims decimal precision per row (e.g. Decimal(2, 0, 21)); Scarlet widens
  // uniformly. The values agree, so pin Scarlet's precision with samePaths.
  private def same(sql: String, rows: List[Vector[Cell]]): Unit =
    val (actual, _) = samePaths(sql, tables)
    actual shouldBe rows

  "decimal plus and minus integers" should "match DuckDB" in {
    same(
      "select k, dec + n from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(13, 2, 1123L)),
        Vector(Cell.Int32(2), Cell.Decimal(13, 2, 1544L)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Decimal(13, 2, 2100L)),
        Vector(Cell.Int32(5), Cell.Decimal(13, 2, -500L)),
        Vector(Cell.Int32(6), Cell.Decimal(13, 2, 250L)),
        Vector(Cell.Int32(7), Cell.Decimal(13, 2, 10999L)),
        Vector(Cell.Int32(8), Cell.Decimal(13, 2, 2100L)),
      ),
    )
    same(
      "select k, dec + big from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(18, 2, 100123L)),
        Vector(Cell.Int32(2), Cell.Decimal(18, 2, 199544L)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Decimal(18, 2, 200100L)),
        Vector(Cell.Int32(5), Cell.Decimal(18, 2, -5000L)),
        Vector(Cell.Int32(6), Cell.Decimal(18, 2, 250L)),
        Vector(Cell.Int32(7), Cell.Decimal(18, 2, 10000899L)),
        Vector(Cell.Int32(8), Cell.Decimal(18, 2, 200100L)),
      ),
    )
    same(
      "select k, dec - n from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(13, 2, -877L)),
        Vector(Cell.Int32(2), Cell.Decimal(13, 2, -2456L)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Decimal(13, 2, -1900L)),
        Vector(Cell.Int32(5), Cell.Decimal(13, 2, 500L)),
        Vector(Cell.Int32(6), Cell.Decimal(13, 2, 250L)),
        Vector(Cell.Int32(7), Cell.Decimal(13, 2, -9001L)),
        Vector(Cell.Int32(8), Cell.Decimal(13, 2, -1900L)),
      ),
    )
    same(
      "select k, n + dec from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(13, 2, 1123L)),
        Vector(Cell.Int32(2), Cell.Decimal(13, 2, 1544L)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Decimal(13, 2, 2100L)),
        Vector(Cell.Int32(5), Cell.Decimal(13, 2, -500L)),
        Vector(Cell.Int32(6), Cell.Decimal(13, 2, 250L)),
        Vector(Cell.Int32(7), Cell.Decimal(13, 2, 10999L)),
        Vector(Cell.Int32(8), Cell.Decimal(13, 2, 2100L)),
      ),
    )
    same(
      "select k, dec + 1 from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(13, 2, 223L)),
        Vector(Cell.Int32(2), Cell.Decimal(13, 2, -356L)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Decimal(13, 2, 200L)),
        Vector(Cell.Int32(5), Cell.Decimal(13, 2, 100L)),
        Vector(Cell.Int32(6), Cell.Decimal(13, 2, 350L)),
        Vector(Cell.Int32(7), Cell.Decimal(13, 2, 1099L)),
        Vector(Cell.Int32(8), Cell.Decimal(13, 2, 200L)),
      ),
    )
  }

  "decimal times integers" should "match DuckDB" in {
    same(
      "select k, dec * n from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(18, 2, 1230L)),
        Vector(Cell.Int32(2), Cell.Decimal(18, 2, -9120L)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Decimal(18, 2, 2000L)),
        Vector(Cell.Int32(5), Cell.Decimal(18, 2, 0L)),
        Vector(Cell.Int32(6), Cell.Decimal(18, 2, 0L)),
        Vector(Cell.Int32(7), Cell.Decimal(18, 2, 99900L)),
        Vector(Cell.Int32(8), Cell.Decimal(18, 2, 2000L)),
      ),
    )
    same(
      "select k, dec * big from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(18, 2, 123000L)),
        Vector(Cell.Int32(2), Cell.Decimal(18, 2, -912000L)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Decimal(18, 2, 200000L)),
        Vector(Cell.Int32(5), Cell.Decimal(18, 2, 0L)),
        Vector(Cell.Int32(6), Cell.Decimal(18, 2, 0L)),
        Vector(Cell.Int32(7), Cell.Decimal(18, 2, 99899001L)),
        Vector(Cell.Int32(8), Cell.Decimal(18, 2, 200000L)),
      ),
    )
  }

  "decimal division" should "divide as a decimal, not a double" in {
    /* DuckDB returns Float64 (0.615, -2.28, 0.5, 0.0, 1.25, 4.995, 0.5); Scarlet divides as
     * Decimal(18, 4). */
    val (rows, _) = samePaths("select k, dec / 2 from t order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Decimal(18, 4, 6150L)),
      Vector(Cell.Int32(2), Cell.Decimal(18, 4, -22800L)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Decimal(18, 4, 5000L)),
      Vector(Cell.Int32(5), Cell.Decimal(18, 4, 0L)),
      Vector(Cell.Int32(6), Cell.Decimal(18, 4, 12500L)),
      Vector(Cell.Int32(7), Cell.Decimal(18, 4, 49950L)),
      Vector(Cell.Int32(8), Cell.Decimal(18, 4, 5000L)),
    )
    // DuckDB returns Float64 (0.123, -0.228, 0.05, -0.0, 0.0999, 0.05) and Infinity for n = 0.
    refusedAtCollect("select k, dec / n from t order by k", "divide by zero", tables)
  }

  "decimal comparisons" should "match DuckDB" in {
    agree(
      "select k from t where dec = 1 order by k",
      List(Vector(Cell.Int32(4)), Vector(Cell.Int32(8))),
    )
    agree(
      "select k from t where dec > 1 order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(6)), Vector(Cell.Int32(7))),
    )
    agree("select k from t where dec = 1.23 order by k", List(Vector(Cell.Int32(1))))
    agree(
      "select k from t where dec > big order by k",
      List(Vector(Cell.Int32(5)), Vector(Cell.Int32(6))),
    )
  }

  "decimal aggregates" should "match DuckDB" in {
    agree("select sum(dec) from t", List(Vector(Cell.Decimal(18, 2, 1116L))))
    agree(
      "select g, sum(dec) as tot from t group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Decimal(18, 2, 373L)),
        Vector(Cell.Utf8("b"), Cell.Decimal(18, 2, 643L)),
        Vector(Cell.Utf8("c"), Cell.Decimal(18, 2, 100L)),
      ),
    )
    agree("select avg(dec) from t", List(Vector(Cell.Float64(1.5942857142857143))))
    agree(
      "select min(dec) as lo, max(dec) as hi from t",
      List(Vector(Cell.Decimal(9, 2, -456L), Cell.Decimal(9, 2, 999L))),
    )
    agree("select sum(dec) from empty", List(Vector(Cell.Null)))
    // DuckDB's grouped average for 'b' ends ...335, Scarlet's ...333; both are the same quotient.
    val (rows, _) = samePaths("select g, avg(dec) as a from t group by g order by g", tables)
    rows shouldBe List(
      Vector(Cell.Utf8("a"), Cell.Float64(1.865)),
      Vector(Cell.Utf8("b"), Cell.Float64(2.143333333333333)),
      Vector(Cell.Utf8("c"), Cell.Float64(0.5)),
    )
  }

  "COALESCE and CASE on decimals" should "match DuckDB" in {
    agree(
      "select k, coalesce(dec, 0) from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Decimal(12, 2, 123L)),
        Vector(Cell.Int32(2), Cell.Decimal(12, 2, -456L)),
        Vector(Cell.Int32(3), Cell.Decimal(12, 2, 0L)),
        Vector(Cell.Int32(4), Cell.Decimal(12, 2, 100L)),
        Vector(Cell.Int32(5), Cell.Decimal(12, 2, 0L)),
        Vector(Cell.Int32(6), Cell.Decimal(12, 2, 250L)),
        Vector(Cell.Int32(7), Cell.Decimal(12, 2, 999L)),
        Vector(Cell.Int32(8), Cell.Decimal(12, 2, 100L)),
      ),
    )
    agree(
      "select k, case when dec > 1 then 'big' else 'small' end from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("big")),
        Vector(Cell.Int32(2), Cell.Utf8("small")),
        Vector(Cell.Int32(3), Cell.Utf8("small")),
        Vector(Cell.Int32(4), Cell.Utf8("small")),
        Vector(Cell.Int32(5), Cell.Utf8("small")),
        Vector(Cell.Int32(6), Cell.Utf8("big")),
        Vector(Cell.Int32(7), Cell.Utf8("big")),
        Vector(Cell.Int32(8), Cell.Utf8("small")),
      ),
    )
    agree(
      "select k, case when dec > 1.23 then 'big' when dec < 0 then 'neg' else 'small' end from t order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("small")),
        Vector(Cell.Int32(2), Cell.Utf8("neg")),
        Vector(Cell.Int32(3), Cell.Utf8("small")),
        Vector(Cell.Int32(4), Cell.Utf8("small")),
        Vector(Cell.Int32(5), Cell.Utf8("small")),
        Vector(Cell.Int32(6), Cell.Utf8("big")),
        Vector(Cell.Int32(7), Cell.Utf8("big")),
        Vector(Cell.Int32(8), Cell.Utf8("small")),
      ),
    )
    // DuckDB coalesces with 1.5 (NULL row becomes 1.50); Scarlet refuses the decimal literal.
    refusedAtCollect(
      "select k, coalesce(dec, 1.5) from t order by k",
      "that function is not supported",
      tables,
    )
  }

  "decimal arithmetic over an empty input" should "return no rows" in {
    agree("select k, dec + n from empty order by k", List.empty)
  }
