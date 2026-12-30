package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1110: `SUBSTRING` (both syntaxes), `POSITION`/`STRPOS` and `LENGTH` with zero,
 * negative and out-of-range arguments, empty strings, `NULL`s and non-ASCII text, with the results
 * in `WHERE` and `GROUP BY`. Negative and zero starts and plain `strpos` were covered in
 * 801/894/882; this suite takes the out-of-range, `POSITION`-syntax, `length` and grouping forms.
 * Every query runs through [[SqlQueryCheck.agreePaths]] except non-literal bounds, pinned with
 * [[SqlQueryCheck.refused]].
 */
final class TestSubstringPositionEdges1110 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val w: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableStrings(
        "s",
        Array("hello", "world", "", "éclair", "banana", "aa", "hello", "x"),
        Array(true, true, true, true, true, true, true, false),
      ),
      WideInput.ints("n", Array(2, 3, 1, 4, 2, 1, 2, 5)),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("w" -> w)

  private def texts(values: (Int, Option[String])*): List[Vector[Cell]] =
    values.toList.map { case (id, value) =>
      Vector(Cell.Int32(id), value.fold(Cell.Null: Cell)(Cell.Utf8.apply))
    }

  private def positions(values: (Int, Option[Int])*): List[Vector[Cell]] =
    values.toList.map { case (id, value) =>
      Vector(Cell.Int32(id), value.fold(Cell.Null: Cell)(Cell.Int32.apply))
    }

  "a middle slice" should "agree in both syntaxes" in {
    duckPaths("select id, substring(s, 2, 3) from w order by id", tables)
    duckPaths("select id, substring(s from 2 for 3) from w order by id", tables)
  }

  "a tail slice" should "agree in substr form" in {
    agreePaths(
      "select id, substr(s, 2) from w order by id",
      texts(
        (1, Some("ello")),
        (2, Some("orld")),
        (3, Some("")),
        (4, Some("clair")),
        (5, Some("anana")),
        (6, Some("a")),
        (7, Some("ello")),
        (8, None),
      ),
      tables,
    )
  }

  "a start past the end" should "be empty, except for null" in {
    val expected = texts(
      (1, Some("")),
      (2, Some("")),
      (3, Some("")),
      (4, Some("")),
      (5, Some("")),
      (6, Some("")),
      (7, Some("")),
      (8, None),
    )
    agreePaths("select id, substring(s, 100) from w order by id", expected, tables)
    agreePaths("select id, substring(s, 100, 2) from w order by id", expected, tables)
  }

  "a length past the end" should "keep the rest of the string" in {
    agreePaths(
      "select id, substring(s, 1, 100) from w order by id",
      texts(
        (1, Some("hello")),
        (2, Some("world")),
        (3, Some("")),
        (4, Some("éclair")),
        (5, Some("banana")),
        (6, Some("aa")),
        (7, Some("hello")),
        (8, None),
      ),
      tables,
    )
  }

  "a zero start" should "shift the window one character left" in {
    duckPaths("select id, substring(s, 0, 3) from w order by id", tables)
    duckPaths("select id, substring(s from 0 for 3) from w order by id", tables)
  }

  "a negative start with a length" should "take from the end" in {
    agreePaths(
      "select id, substring(s, -1, 1) from w order by id",
      texts(
        (1, Some("o")),
        (2, Some("d")),
        (3, Some("")),
        (4, Some("r")),
        (5, Some("a")),
        (6, Some("a")),
        (7, Some("o")),
        (8, None),
      ),
      tables,
    )
  }

  "a position lookup" should "agree in POSITION syntax" in {
    duckPaths("select id, position('a' in s) from w order by id", tables)
  }

  "a strpos lookup" should "agree with POSITION" in {
    agreePaths(
      "select id, strpos(s, 'l') from w order by id",
      positions(
        (1, Some(3)),
        (2, Some(4)),
        (3, Some(0)),
        (4, Some(3)),
        (5, Some(0)),
        (6, Some(0)),
        (7, Some(3)),
        (8, None),
      ),
      tables,
    )
  }

  "a length" should "count characters, including the empty string" in {
    agreePaths(
      "select id, length(s) from w order by id",
      positions(
        (1, Some(5)),
        (2, Some(5)),
        (3, Some(0)),
        (4, Some(6)),
        (5, Some(6)),
        (6, Some(2)),
        (7, Some(5)),
        (8, None),
      ),
      tables,
    )
  }

  "a substring in WHERE" should "stay refused by name: a computed string compared with a literal" in {
    // DuckDB returns ids 1 and 7. SqlPred.compareSide takes no string literal on the other side.
    refused(
      "select id from w where substring(s, 1, 1) = 'h' order by id",
      "a string is not supported",
      tables,
    )
  }

  "a position in WHERE" should "filter on presence" in {
    agreePaths(
      "select id from w where position('a' in s) > 0 order by id",
      List(Vector(Cell.Int32(4)), Vector(Cell.Int32(5)), Vector(Cell.Int32(6))),
      tables,
    )
  }

  "a group by substring" should "count per first character" in {
    agreePaths(
      "select substring(s, 1, 1), count(*) from w group by substring(s, 1, 1) order by 1 asc nulls last",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("a"), Cell.Int64(1L)),
        Vector(Cell.Utf8("b"), Cell.Int64(1L)),
        Vector(Cell.Utf8("h"), Cell.Int64(2L)),
        Vector(Cell.Utf8("w"), Cell.Int64(1L)),
        Vector(Cell.Utf8("é"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "a group by length" should "count per length" in {
    agreePaths(
      "select length(s), count(*) from w group by length(s) order by 1 asc nulls last",
      List(
        Vector(Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Int64(3L)),
        Vector(Cell.Int32(6), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "a column start" should "stay refused by name: non-literal bounds" in {
    refused("select id, substring(s, n) from w order by id", "not supported", tables)
  }

  "a column length" should "stay refused by name: non-literal bounds" in {
    refused("select id, substring(s, 2, n) from w order by id", "not supported", tables)
  }

  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7)),
      WideInput.nullableStrings(
        "s",
        Array("a😀b", "😀😀", "x", "", "a😀b", "e\u0301x", "plain"),
        Array(true, true, true, true, false, true, true),
      ),
    ),
    1,
  )
  private val unicodeTables: Map[String, Dataset[Row]] = Map("u" -> u)

  "a substring with supplementary characters" should "count code points" in {
    agreePaths(
      "select id, substring(s, 2, 1) from u order by id",
      texts(
        (1, Some("😀")),
        (2, Some("😀")),
        (3, Some("")),
        (4, Some("")),
        (5, None),
        (6, Some("\u0301")),
        (7, Some("l")),
      ),
      unicodeTables,
    )
    agreePaths(
      "select id, substring(s from 1 for 2) from u order by id",
      texts(
        (1, Some("a😀")),
        (2, Some("😀😀")),
        (3, Some("x")),
        (4, Some("")),
        (5, None),
        (6, Some("e\u0301")),
        (7, Some("pl")),
      ),
      unicodeTables,
    )
  }

  it should "keep position and WHERE filtering aligned with DuckDB" in {
    agreePaths(
      "select id, position('b' in s) from u order by id",
      positions(
        (1, Some(3)),
        (2, Some(0)),
        (3, Some(0)),
        (4, Some(0)),
        (5, None),
        (6, Some(0)),
        (7, Some(0)),
      ),
      unicodeTables,
    )
    agreePaths(
      "select id from u where position('b' in s) = 3 order by id",
      List(Vector(Cell.Int32(1))),
      unicodeTables,
    )
  }

  it should "handle repeated dictionary strings over 131,073 rows" in {
    val rows = 131073
    val big = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(rows)(identity)),
        WideInput.strings(
          "s",
          Array.tabulate(rows)(i => if i % 3 == 0 then "a😀b" else "plain"),
        ),
      ),
      2,
    )
    val (result, _) = samePaths(
      "select substring(s, 2, 1) as c, count(*) as n from big group by substring(s, 2, 1) order by c nulls last",
      Map("big" -> big),
    )
    result shouldBe List(
      Vector(Cell.Utf8("l"), Cell.Int64(87382L)),
      Vector(Cell.Utf8("😀"), Cell.Int64(43691L)),
    )
  }
