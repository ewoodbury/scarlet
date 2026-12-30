package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1361: string functions (TRIM/LTRIM/RTRIM, LPAD/RPAD, REPLACE, CONCAT, CONCAT_WS,
 * `||`, LEFT/RIGHT, REVERSE, LOWER/UPPER, LENGTH) over NULL, empty, space-padded, accented, CJK
 * and emoji values, used not only as projections but also in WHERE, GROUP BY keys, ORDER BY keys
 * and equi-join keys. Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on and off,
 * the row path, and the DuckDB oracle).
 */
final class TestDifferentialStringFunctions1361
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "id",
          ColumnKind.Int32,
          Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12).map(Cell.Int32.apply),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          Vector(
            Cell.Null,
            Cell.Utf8(""),
            Cell.Utf8("  hi  "),
            Cell.Utf8("héllo"),
            Cell.Utf8("漢字"),
            Cell.Utf8("a😀b"),
            Cell.Utf8("AbC"),
            Cell.Utf8("aa"),
            Cell.Utf8("  "),
            Cell.Utf8("x"),
            Cell.Utf8("Héllo"),
            Cell.Utf8("hi"),
          ),
        ),
      ),
      2,
    ),
  )

  private def agree(sql: String, expected: List[Vector[Cell]]): Unit =
    agreePaths(sql, expected, tables)

  "trim, ltrim and rtrim" should "agree in a projection" in {
    agree(
      "select id, trim(s), ltrim(s), rtrim(s) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null, Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("")),
        Vector(Cell.Int32(3), Cell.Utf8("hi"), Cell.Utf8("hi  "), Cell.Utf8("  hi")),
        Vector(Cell.Int32(4), Cell.Utf8("héllo"), Cell.Utf8("héllo"), Cell.Utf8("héllo")),
        Vector(Cell.Int32(5), Cell.Utf8("漢字"), Cell.Utf8("漢字"), Cell.Utf8("漢字")),
        Vector(Cell.Int32(6), Cell.Utf8("a😀b"), Cell.Utf8("a😀b"), Cell.Utf8("a😀b")),
        Vector(Cell.Int32(7), Cell.Utf8("AbC"), Cell.Utf8("AbC"), Cell.Utf8("AbC")),
        Vector(Cell.Int32(8), Cell.Utf8("aa"), Cell.Utf8("aa"), Cell.Utf8("aa")),
        Vector(Cell.Int32(9), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("")),
        Vector(Cell.Int32(10), Cell.Utf8("x"), Cell.Utf8("x"), Cell.Utf8("x")),
        Vector(Cell.Int32(11), Cell.Utf8("Héllo"), Cell.Utf8("Héllo"), Cell.Utf8("Héllo")),
        Vector(Cell.Int32(12), Cell.Utf8("hi"), Cell.Utf8("hi"), Cell.Utf8("hi")),
      ),
    )
  }

  "lower and upper" should "agree in a projection" in {
    agree(
      "select id, lower(s), upper(s) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
        Vector(Cell.Int32(3), Cell.Utf8("  hi  "), Cell.Utf8("  HI  ")),
        Vector(Cell.Int32(4), Cell.Utf8("héllo"), Cell.Utf8("HÉLLO")),
        Vector(Cell.Int32(5), Cell.Utf8("漢字"), Cell.Utf8("漢字")),
        Vector(Cell.Int32(6), Cell.Utf8("a😀b"), Cell.Utf8("A😀B")),
        Vector(Cell.Int32(7), Cell.Utf8("abc"), Cell.Utf8("ABC")),
        Vector(Cell.Int32(8), Cell.Utf8("aa"), Cell.Utf8("AA")),
        Vector(Cell.Int32(9), Cell.Utf8("  "), Cell.Utf8("  ")),
        Vector(Cell.Int32(10), Cell.Utf8("x"), Cell.Utf8("X")),
        Vector(Cell.Int32(11), Cell.Utf8("héllo"), Cell.Utf8("HÉLLO")),
        Vector(Cell.Int32(12), Cell.Utf8("hi"), Cell.Utf8("HI")),
      ),
    )
  }

  "length" should "agree in a projection, excluding the emoji row" in {
    // Row 6 ("a😀b") is covered by the pending emoji test below: Scarlet counts UTF-16 code
    // units (length 4), DuckDB counts code points (length 3).
    agree(
      "select id, length(s) from t where id <> 6 order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(3), Cell.Int32(6)),
        Vector(Cell.Int32(4), Cell.Int32(5)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(7), Cell.Int32(3)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
        Vector(Cell.Int32(9), Cell.Int32(2)),
        Vector(Cell.Int32(10), Cell.Int32(1)),
        Vector(Cell.Int32(11), Cell.Int32(5)),
        Vector(Cell.Int32(12), Cell.Int32(2)),
      ),
    )
  }

  "length on an emoji" should "agree" in {
    // Finding: Scarlet counts UTF-16 code units, so length('a😀b') is 4 and length('😀') is 2;
    // DuckDB counts code points, 3 and 1.
    pending
    agree("select length(s) from t where id = 6", List(Vector(Cell.Int32(3))))
  }

  "left and right" should "agree, including negative counts, in a projection, excluding the emoji row" in {
    // Row 6 ("a😀b") is covered by the pending emoji test below: Scarlet splits by UTF-16 code
    // unit, so left(s, 2) is "a" plus a lone high surrogate; DuckDB counts code points.
    agree(
      "select id, left(s, 2), right(s, 2), left(s, -1), right(s, -1) from t where id <> 6 order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null, Cell.Null, Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("")),
        Vector(
          Cell.Int32(3),
          Cell.Utf8("  "),
          Cell.Utf8("  "),
          Cell.Utf8("  hi "),
          Cell.Utf8(" hi  "),
        ),
        Vector(
          Cell.Int32(4),
          Cell.Utf8("hé"),
          Cell.Utf8("lo"),
          Cell.Utf8("héll"),
          Cell.Utf8("éllo"),
        ),
        Vector(Cell.Int32(5), Cell.Utf8("漢字"), Cell.Utf8("漢字"), Cell.Utf8("漢"), Cell.Utf8("字")),
        Vector(Cell.Int32(7), Cell.Utf8("Ab"), Cell.Utf8("bC"), Cell.Utf8("Ab"), Cell.Utf8("bC")),
        Vector(Cell.Int32(8), Cell.Utf8("aa"), Cell.Utf8("aa"), Cell.Utf8("a"), Cell.Utf8("a")),
        Vector(Cell.Int32(9), Cell.Utf8("  "), Cell.Utf8("  "), Cell.Utf8(" "), Cell.Utf8(" ")),
        Vector(Cell.Int32(10), Cell.Utf8("x"), Cell.Utf8("x"), Cell.Utf8(""), Cell.Utf8("")),
        Vector(
          Cell.Int32(11),
          Cell.Utf8("Hé"),
          Cell.Utf8("lo"),
          Cell.Utf8("Héll"),
          Cell.Utf8("éllo"),
        ),
        Vector(Cell.Int32(12), Cell.Utf8("hi"), Cell.Utf8("hi"), Cell.Utf8("h"), Cell.Utf8("i")),
      ),
    )
  }

  "left and right on an emoji" should "agree" in {
    // Finding: Scarlet splits by UTF-16 code unit: left('a😀b', 2) is "a" plus a lone high
    // surrogate, right(s, 2) is a lone low surrogate plus "b". DuckDB returns "a😀" and "😀b".
    pending
    agree(
      "select left(s, 2), right(s, 2) from t where id = 6",
      List(Vector(Cell.Utf8("a😀"), Cell.Utf8("😀b"))),
    )
  }

  "reverse" should "agree, by grapheme cluster, in a projection" in {
    agree(
      "select id, reverse(s) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Utf8("")),
        Vector(Cell.Int32(3), Cell.Utf8("  ih  ")),
        Vector(Cell.Int32(4), Cell.Utf8("olléh")),
        Vector(Cell.Int32(5), Cell.Utf8("字漢")),
        Vector(Cell.Int32(6), Cell.Utf8("b😀a")),
        Vector(Cell.Int32(7), Cell.Utf8("CbA")),
        Vector(Cell.Int32(8), Cell.Utf8("aa")),
        Vector(Cell.Int32(9), Cell.Utf8("  ")),
        Vector(Cell.Int32(10), Cell.Utf8("x")),
        Vector(Cell.Int32(11), Cell.Utf8("olléH")),
        Vector(Cell.Int32(12), Cell.Utf8("ih")),
      ),
    )
  }

  "replace" should "agree in a projection" in {
    agree(
      "select id, replace(s, 'a', 'X'), replace(s, 'é', 'e') from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
        Vector(Cell.Int32(3), Cell.Utf8("  hi  "), Cell.Utf8("  hi  ")),
        Vector(Cell.Int32(4), Cell.Utf8("héllo"), Cell.Utf8("hello")),
        Vector(Cell.Int32(5), Cell.Utf8("漢字"), Cell.Utf8("漢字")),
        Vector(Cell.Int32(6), Cell.Utf8("X😀b"), Cell.Utf8("a😀b")),
        Vector(Cell.Int32(7), Cell.Utf8("AbC"), Cell.Utf8("AbC")),
        Vector(Cell.Int32(8), Cell.Utf8("XX"), Cell.Utf8("aa")),
        Vector(Cell.Int32(9), Cell.Utf8("  "), Cell.Utf8("  ")),
        Vector(Cell.Int32(10), Cell.Utf8("x"), Cell.Utf8("x")),
        Vector(Cell.Int32(11), Cell.Utf8("Héllo"), Cell.Utf8("Hello")),
        Vector(Cell.Int32(12), Cell.Utf8("hi"), Cell.Utf8("hi")),
      ),
    )
  }

  "lpad and rpad" should "agree in a projection" in {
    agree(
      "select id, lpad(s, 4, '-'), rpad(s, 4, '-') from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Utf8("----"), Cell.Utf8("----")),
        Vector(Cell.Int32(3), Cell.Utf8("  hi"), Cell.Utf8("  hi")),
        Vector(Cell.Int32(4), Cell.Utf8("héll"), Cell.Utf8("héll")),
        Vector(Cell.Int32(5), Cell.Utf8("--漢字"), Cell.Utf8("漢字--")),
        Vector(Cell.Int32(6), Cell.Utf8("-a😀b"), Cell.Utf8("a😀b-")),
        Vector(Cell.Int32(7), Cell.Utf8("-AbC"), Cell.Utf8("AbC-")),
        Vector(Cell.Int32(8), Cell.Utf8("--aa"), Cell.Utf8("aa--")),
        Vector(Cell.Int32(9), Cell.Utf8("--  "), Cell.Utf8("  --")),
        Vector(Cell.Int32(10), Cell.Utf8("---x"), Cell.Utf8("x---")),
        Vector(Cell.Int32(11), Cell.Utf8("Héll"), Cell.Utf8("Héll")),
        Vector(Cell.Int32(12), Cell.Utf8("--hi"), Cell.Utf8("hi--")),
      ),
    )
  }

  "|| propagates NULL while concat skips it" should "agree in a projection" in {
    agree(
      "select id, s || '!', concat(s, '!') from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null, Cell.Utf8("!")),
        Vector(Cell.Int32(2), Cell.Utf8("!"), Cell.Utf8("!")),
        Vector(Cell.Int32(3), Cell.Utf8("  hi  !"), Cell.Utf8("  hi  !")),
        Vector(Cell.Int32(4), Cell.Utf8("héllo!"), Cell.Utf8("héllo!")),
        Vector(Cell.Int32(5), Cell.Utf8("漢字!"), Cell.Utf8("漢字!")),
        Vector(Cell.Int32(6), Cell.Utf8("a😀b!"), Cell.Utf8("a😀b!")),
        Vector(Cell.Int32(7), Cell.Utf8("AbC!"), Cell.Utf8("AbC!")),
        Vector(Cell.Int32(8), Cell.Utf8("aa!"), Cell.Utf8("aa!")),
        Vector(Cell.Int32(9), Cell.Utf8("  !"), Cell.Utf8("  !")),
        Vector(Cell.Int32(10), Cell.Utf8("x!"), Cell.Utf8("x!")),
        Vector(Cell.Int32(11), Cell.Utf8("Héllo!"), Cell.Utf8("Héllo!")),
        Vector(Cell.Int32(12), Cell.Utf8("hi!"), Cell.Utf8("hi!")),
      ),
    )
  }

  "concat_ws skips NULL arguments" should "agree in a projection" in {
    agree(
      "select id, concat_ws('-', s, 'z'), concat_ws('-', null, s) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("z"), Cell.Utf8("")),
        Vector(Cell.Int32(2), Cell.Utf8("-z"), Cell.Utf8("")),
        Vector(Cell.Int32(3), Cell.Utf8("  hi  -z"), Cell.Utf8("  hi  ")),
        Vector(Cell.Int32(4), Cell.Utf8("héllo-z"), Cell.Utf8("héllo")),
        Vector(Cell.Int32(5), Cell.Utf8("漢字-z"), Cell.Utf8("漢字")),
        Vector(Cell.Int32(6), Cell.Utf8("a😀b-z"), Cell.Utf8("a😀b")),
        Vector(Cell.Int32(7), Cell.Utf8("AbC-z"), Cell.Utf8("AbC")),
        Vector(Cell.Int32(8), Cell.Utf8("aa-z"), Cell.Utf8("aa")),
        Vector(Cell.Int32(9), Cell.Utf8("  -z"), Cell.Utf8("  ")),
        Vector(Cell.Int32(10), Cell.Utf8("x-z"), Cell.Utf8("x")),
        Vector(Cell.Int32(11), Cell.Utf8("Héllo-z"), Cell.Utf8("Héllo")),
        Vector(Cell.Int32(12), Cell.Utf8("hi-z"), Cell.Utf8("hi")),
      ),
    )
  }

  "trim in WHERE" should "be refused by name" in {
    // Finding: a string-function expression on a WHERE comparison side is refused with
    // "a string is not supported"; DuckDB answers `trim(s) = 'hi'` with ids 3 and 12.
    refused(
      "select id from t where trim(s) = 'hi' order by id",
      "a string is not supported",
      tables,
    )
  }

  "lower in WHERE" should "be refused by name" in {
    // Finding: DuckDB answers `lower(s) = 'héllo'` with ids 4 and 11.
    refused(
      "select id from t where lower(s) = 'héllo' order by id",
      "a string is not supported",
      tables,
    )
  }

  "length in WHERE" should "agree" in {
    agree(
      "select id from t where length(s) > 2 order by id",
      List(
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
        Vector(Cell.Int32(6)),
        Vector(Cell.Int32(7)),
        Vector(Cell.Int32(11)),
      ),
    )
  }

  "left in WHERE" should "be refused by name" in {
    // Finding: DuckDB answers `left(s, 2) = '  '` with ids 3 and 9.
    refused(
      "select id from t where left(s, 2) = '  ' order by id",
      "a string is not supported",
      tables,
    )
  }

  "reverse in WHERE" should "be refused by name" in {
    // Finding: DuckDB answers `reverse(s) = 'b😀a'` with id 6.
    refused(
      "select id from t where reverse(s) = 'b😀a' order by id",
      "a string is not supported",
      tables,
    )
  }

  "concat in WHERE" should "be refused by name" in {
    // Finding: DuckDB answers `concat(s, '!') = '!'` with ids 1 and 2 (CONCAT skips NULL).
    refused(
      "select id from t where concat(s, '!') = '!' order by id",
      "a string is not supported",
      tables,
    )
  }

  "trim as a GROUP BY key" should "be refused by name" in {
    // Finding: a string-function expression as a GROUP BY key is refused with "that SQL syntax
    // is not supported"; DuckDB groups the trimmed values ("" count 2, "hi" count 2, ...).
    refused(
      "select trim(s), count(*) from t group by trim(s) order by 1 nulls last",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "lower as a GROUP BY key" should "agree, folding case variants together" in {
    agree(
      "select lower(s), count(*) from t group by lower(s) order by 1 nulls last",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("  "), Cell.Int64(1L)),
        Vector(Cell.Utf8("  hi  "), Cell.Int64(1L)),
        Vector(Cell.Utf8("aa"), Cell.Int64(1L)),
        Vector(Cell.Utf8("abc"), Cell.Int64(1L)),
        Vector(Cell.Utf8("a😀b"), Cell.Int64(1L)),
        Vector(Cell.Utf8("hi"), Cell.Int64(1L)),
        Vector(Cell.Utf8("héllo"), Cell.Int64(2L)),
        Vector(Cell.Utf8("x"), Cell.Int64(1L)),
        Vector(Cell.Utf8("漢字"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }

  "length as a GROUP BY key" should "agree, excluding the emoji row" in {
    // Row 6 is excluded for the UTF-16 length mismatch documented in the emoji test above.
    agree(
      "select length(s), count(*) from t where id <> 6 group by length(s) order by 1 nulls last",
      List(
        Vector(Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(4L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Int64(2L)),
        Vector(Cell.Int32(6), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }

  "left as a GROUP BY key" should "agree, excluding the emoji row" in {
    // Row 6 is excluded for the UTF-16 left/right mismatch documented in the emoji test above.
    agree(
      "select left(s, 1), count(*) from t where id <> 6 group by left(s, 1) order by 1 nulls last",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8(" "), Cell.Int64(2L)),
        Vector(Cell.Utf8("A"), Cell.Int64(1L)),
        Vector(Cell.Utf8("H"), Cell.Int64(1L)),
        Vector(Cell.Utf8("a"), Cell.Int64(1L)),
        Vector(Cell.Utf8("h"), Cell.Int64(2L)),
        Vector(Cell.Utf8("x"), Cell.Int64(1L)),
        Vector(Cell.Utf8("漢"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }

  "replace as a GROUP BY key" should "agree" in {
    agree(
      "select replace(s, 'a', 'X'), count(*) from t group by replace(s, 'a', 'X') order by 1 nulls last",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("  "), Cell.Int64(1L)),
        Vector(Cell.Utf8("  hi  "), Cell.Int64(1L)),
        Vector(Cell.Utf8("AbC"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Héllo"), Cell.Int64(1L)),
        Vector(Cell.Utf8("XX"), Cell.Int64(1L)),
        Vector(Cell.Utf8("X😀b"), Cell.Int64(1L)),
        Vector(Cell.Utf8("hi"), Cell.Int64(1L)),
        Vector(Cell.Utf8("héllo"), Cell.Int64(1L)),
        Vector(Cell.Utf8("x"), Cell.Int64(1L)),
        Vector(Cell.Utf8("漢字"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }

  "trim in ORDER BY" should "agree" in {
    agree(
      "select id, trim(s) from t order by trim(s) nulls last, id",
      List(
        Vector(Cell.Int32(2), Cell.Utf8("")),
        Vector(Cell.Int32(9), Cell.Utf8("")),
        Vector(Cell.Int32(7), Cell.Utf8("AbC")),
        Vector(Cell.Int32(11), Cell.Utf8("Héllo")),
        Vector(Cell.Int32(8), Cell.Utf8("aa")),
        Vector(Cell.Int32(6), Cell.Utf8("a😀b")),
        Vector(Cell.Int32(3), Cell.Utf8("hi")),
        Vector(Cell.Int32(12), Cell.Utf8("hi")),
        Vector(Cell.Int32(4), Cell.Utf8("héllo")),
        Vector(Cell.Int32(10), Cell.Utf8("x")),
        Vector(Cell.Int32(5), Cell.Utf8("漢字")),
        Vector(Cell.Int32(1), Cell.Null),
      ),
    )
  }

  "length in ORDER BY" should "agree, excluding the emoji row" in {
    // Row 6 is excluded for the UTF-16 length mismatch documented in the emoji test above.
    agree(
      "select id, length(s) from t where id <> 6 order by length(s) nulls last, id",
      List(
        Vector(Cell.Int32(2), Cell.Int32(0)),
        Vector(Cell.Int32(10), Cell.Int32(1)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(8), Cell.Int32(2)),
        Vector(Cell.Int32(9), Cell.Int32(2)),
        Vector(Cell.Int32(12), Cell.Int32(2)),
        Vector(Cell.Int32(7), Cell.Int32(3)),
        Vector(Cell.Int32(4), Cell.Int32(5)),
        Vector(Cell.Int32(11), Cell.Int32(5)),
        Vector(Cell.Int32(3), Cell.Int32(6)),
        Vector(Cell.Int32(1), Cell.Null),
      ),
    )
  }

  "lower as an equi-join key" should "be refused by name" in {
    // Finding: a string-function expression in an equi-join ON clause is refused with
    // "that SQL syntax is not supported"; DuckDB returns ids 2-12 with their lower(s) keys.
    refused(
      "select t.id, d.k from t join (select distinct lower(s) as k from t) as d " +
        "on lower(t.s) = d.k order by t.id",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "lower as a LEFT JOIN key" should "be refused by name" in {
    // Finding: DuckDB returns all 12 ids, id 1 with a NULL key.
    refused(
      "select t.id, d.k from t left join (select distinct lower(s) as k from t) as d " +
        "on lower(t.s) = d.k order by t.id",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "trim as an equi-join key" should "be refused by name" in {
    // Finding: DuckDB returns ids 2-12 with their trim(s) keys.
    refused(
      "select t.id, d.k from t join (select distinct trim(s) as k from t) as d " +
        "on trim(t.s) = d.k order by t.id",
      "that SQL syntax is not supported",
      tables,
    )
  }
