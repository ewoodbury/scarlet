package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * String comparisons against DuckDB, pinned with [[SqlQueryCheck.agreePaths]] (optimize on and
 * off, the row path, and the DuckDB oracle). The fixture covers the empty string, prefixes,
 * leading and trailing spaces, upper versus lower case, digit strings, composed versus decomposed
 * Unicode, a supplementary character beside `U+FFFF`, `NULL`s, and duplicates.
 *
 * Order is by Unicode code point, as DuckDB's UTF-8 order is: a supplementary character orders
 * after every BMP character, including `U+FFFF`. Composed and decomposed spellings stay different.
 * String literals compare as text beside a text column and beside another string literal.
 * `COLLATE` stays refused by name.
 */
final class TestStringComparisonEdges975 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "s" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20).map(
            Cell.Int32.apply,
          ),
        ),
        input(
          "a",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8(""),
            Cell.Utf8("a"),
            Cell.Utf8("A"),
            Cell.Utf8("a "),
            Cell.Utf8(" a"),
            Cell.Utf8("ab"),
            Cell.Utf8("abc"),
            Cell.Utf8("ab "),
            Cell.Utf8("10"),
            Cell.Utf8("2"),
            Cell.Utf8("9"),
            Cell.Utf8("10a"),
            Cell.Utf8("é"), // composed U+00E9
            Cell.Utf8("é"), // decomposed e + U+0301
            Cell.Utf8("😀"), // U+1F600
            Cell.Utf8("￿"), // U+FFFF
            Cell.Utf8("a"),
            Cell.Null,
            Cell.Utf8(""),
            Cell.Utf8("B"),
          ),
        ),
        input(
          "b",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("a"),
            Cell.Utf8(""),
            Cell.Utf8("a"),
            Cell.Utf8("a"),
            Cell.Utf8("a"),
            Cell.Utf8("a"),
            Cell.Utf8("ab"),
            Cell.Utf8("ab"),
            Cell.Utf8("9"),
            Cell.Utf8("10"),
            Cell.Utf8("10"),
            Cell.Utf8("10"),
            Cell.Utf8("é"),
            Cell.Utf8("é"),
            Cell.Utf8("￿"),
            Cell.Utf8("😀"),
            Cell.Utf8("A"),
            Cell.Null,
            Cell.Null,
            Cell.Utf8("a"),
          ),
        ),
      ),
      2,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("a", ColumnKind.Utf8, Vector.empty),
        input("b", ColumnKind.Utf8, Vector.empty),
      ),
      1,
    ),
  )

  /** `(k, flag)` rows for `k` from 1, with `None` as a `NULL` flag. */
  private def flags(values: List[Option[Boolean]]): List[Vector[Cell]] =
    values.zipWithIndex.map { case (flag, index) =>
      Vector(Cell.Int32(index + 1), flag.fold(Cell.Null)(Cell.Bool.apply))
    }

  private val t = Some(true)
  private val f = Some(false)
  private val n = None

  "equality with a literal" should "be case sensitive, with NULL unknown" in {
    agreePaths(
      "select k, a = 'a' as eq from s order by k",
      flags(List(f, t, f, f, f, f, f, f, f, f, f, f, f, f, f, f, t, n, f, f)),
      tables,
    )
    agreePaths(
      "select k, a = 'A' as eq from s order by k",
      flags(List(f, f, t, f, f, f, f, f, f, f, f, f, f, f, f, f, f, n, f, f)),
      tables,
    )
  }

  "less than a literal" should "order digits and spaces by code point" in {
    agreePaths(
      "select k, a < 'b' as lt from s order by k",
      flags(List(t, t, t, t, t, t, t, t, t, t, t, t, f, f, f, f, t, n, t, t)),
      tables,
    )
    agreePaths(
      "select k, a <= 'a ' as le from s order by k",
      flags(List(t, t, t, t, t, f, f, f, t, t, t, t, f, f, f, f, t, n, t, t)),
      tables,
    )
  }

  "greater than a literal" should "order prefixes and trailing spaces" in {
    agreePaths(
      "select k, a > 'ab' as gt from s order by k",
      flags(List(f, f, f, f, f, f, t, t, f, f, f, f, t, t, t, t, f, n, f, f)),
      tables,
    )
    agreePaths(
      "select k, a >= 'ab' as ge from s order by k",
      flags(List(f, f, f, f, f, t, t, t, f, f, f, f, t, t, t, t, f, n, f, f)),
      tables,
    )
  }

  "equality with a column" should "keep composed and decomposed spellings different" in {
    agreePaths(
      "select k, a = b as eq from s order by k",
      flags(List(f, f, f, f, f, f, f, f, f, f, f, f, f, f, f, f, f, n, n, f)),
      tables,
    )
  }

  "less than a column" should "order supplementary characters by code point" in {
    agreePaths(
      "select k, a < b as lt from s order by k",
      flags(List(t, f, t, f, t, f, f, f, t, f, f, f, f, t, f, t, f, n, n, t)),
      tables,
    )
    agreePaths(
      "select k, a <= b as le from s order by k",
      flags(List(t, f, t, f, t, f, f, f, t, f, f, f, f, t, f, t, f, n, n, t)),
      tables,
    )
  }

  "greater than a column" should "order supplementary characters by code point" in {
    agreePaths(
      "select k, a > b as gt from s order by k",
      flags(List(f, t, f, t, f, t, t, t, f, t, t, t, t, f, t, f, t, n, n, f)),
      tables,
    )
    agreePaths(
      "select k, a >= b as ge from s order by k",
      flags(List(f, t, f, t, f, t, t, t, f, t, t, t, t, f, t, f, t, n, n, f)),
      tables,
    )
  }

  "literal versus literal" should "compare as text, with and without a FROM" in {
    agreePaths(
      "select 'a' < 'A' as c, 'Z' < 'a' as c2, '' < 'a' as c3, '10' < '2' as c4, '10' < '9' as c5 from s limit 1",
      List(
        Vector(
          Cell.Bool(false),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(true),
        ),
      ),
      tables,
    )
    agreePaths(
      "select 'é' > 'é' as c, '😀' > '￿' as c2, 'é' = 'é' as c3, '😀' = '😀' as c4 from s limit 1",
      List(Vector(Cell.Bool(true), Cell.Bool(true), Cell.Bool(false), Cell.Bool(true))),
      tables,
    )
    agreePaths(
      "select k from s where 'a' < 'A' order by k",
      List.empty[Vector[Cell]],
      tables,
    )
    agreePaths(
      "select k from s where 'a' < 'b' order by k",
      (1 to 20).map(k => Vector(Cell.Int32(k))).toList,
      tables,
    )
  }

  "ORDER BY a string" should "order by code point, NULLs last" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("")),
      Vector(Cell.Int32(19), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8(" a")),
      Vector(Cell.Int32(9), Cell.Utf8("10")),
      Vector(Cell.Int32(12), Cell.Utf8("10a")),
      Vector(Cell.Int32(10), Cell.Utf8("2")),
      Vector(Cell.Int32(11), Cell.Utf8("9")),
      Vector(Cell.Int32(3), Cell.Utf8("A")),
      Vector(Cell.Int32(20), Cell.Utf8("B")),
      Vector(Cell.Int32(2), Cell.Utf8("a")),
      Vector(Cell.Int32(17), Cell.Utf8("a")),
      Vector(Cell.Int32(4), Cell.Utf8("a ")),
      Vector(Cell.Int32(6), Cell.Utf8("ab")),
      Vector(Cell.Int32(8), Cell.Utf8("ab ")),
      Vector(Cell.Int32(7), Cell.Utf8("abc")),
      Vector(Cell.Int32(14), Cell.Utf8("é")),
      Vector(Cell.Int32(13), Cell.Utf8("é")),
      Vector(Cell.Int32(16), Cell.Utf8("￿")),
      Vector(Cell.Int32(15), Cell.Utf8("😀")),
      Vector(Cell.Int32(18), Cell.Null),
    )
    agreePaths("select k, a from s order by a", expected, tables)
    agreePaths("select k, a from s order by a, k", expected, tables)
  }

  "an empty input" should "give no comparison rows" in {
    agreePaths(
      "select k, a = 'a' as eq from empty order by k",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "COLLATE" should "be refused by name" in {
    refused("select k from s where a collate nocase = 'a' order by k", "COLLATE", tables)
    refused("select k from s where a collate nocase > 'a' order by k", "COLLATE", tables)
    refused("select k, a collate nocase as x from s order by k", "COLLATE", tables)
    refused("select k from s where a collate binary = 'a' order by k", "COLLATE", tables)
  }
