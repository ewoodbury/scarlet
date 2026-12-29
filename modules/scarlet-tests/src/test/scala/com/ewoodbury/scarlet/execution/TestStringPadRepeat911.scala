package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 911: LPAD, RPAD, REPEAT, and REVERSE against the DuckDB oracle. All four already
 * bind (LPAD, RPAD, and REPEAT in `SqlTextCall`, REVERSE in `SqlString`); 882 covers literal
 * arguments. This suite pins the column-driven cases: widths and counts from int and bigint
 * columns, null widths, counts, pads, and inputs, and multi-byte truncation by code point.
 * Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path,
 * and the DuckDB oracle).
 */
final class TestStringPadRepeat911 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
    WideInput.nullableStrings(
      "s",
      Array("abc", "hello", "", "ab", "xy", "héllo", "a😀b", "abc"),
      Array(true, true, true, true, true, true, true, false),
    ),
    WideInput.nullableInts(
      "n",
      Array(5, 2, 3, 0, -2, 5, 4, 2),
      Array(true, true, true, false, true, true, true, true),
    ),
    WideInput.nullableLongs(
      "bn",
      Array(5L, -1L, 0L, 2L, 3L, 4L, 5L, 2L),
      Array.fill(8)(true),
    ),
  )

  "lpad" should "pad and truncate by code point from a width column" in {
    val _ = agreePaths(
      "select lpad(s, n, 'xy') from t order by id",
      List(
        Vector(Cell.Utf8("xyabc")),
        Vector(Cell.Utf8("he")),
        Vector(Cell.Utf8("xyx")),
        Vector(Cell.Null),
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("héllo")),
        Vector(Cell.Utf8("xa😀b")),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  "lpad" should "return null for a null width or pad, and empty for a non-positive width" in {
    val _ = agreePaths(
      "select lpad(s, n, 'x') from t order by id",
      List(
        Vector(Cell.Utf8("xxabc")),
        Vector(Cell.Utf8("he")),
        Vector(Cell.Utf8("xxx")),
        Vector(Cell.Null),
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("héllo")),
        Vector(Cell.Utf8("xa😀b")),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select lpad(s, 4, null), lpad('abc', 0, 'x'), lpad('abc', -3, 'x') from t where id = 1",
      List(Vector(Cell.Null, Cell.Utf8(""), Cell.Utf8(""))),
      input,
    )
  }

  "rpad" should "pad and truncate by code point from a width column" in {
    val _ = agreePaths(
      "select rpad(s, n, 'xy') from t order by id",
      List(
        Vector(Cell.Utf8("abcxy")),
        Vector(Cell.Utf8("he")),
        Vector(Cell.Utf8("xyx")),
        Vector(Cell.Null),
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("héllo")),
        Vector(Cell.Utf8("a😀bx")),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  "rpad" should "return null for a null width, and empty for a non-positive width" in {
    val _ = agreePaths(
      "select rpad(s, n, 'x') from t order by id",
      List(
        Vector(Cell.Utf8("abcxx")),
        Vector(Cell.Utf8("he")),
        Vector(Cell.Utf8("xxx")),
        Vector(Cell.Null),
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("héllo")),
        Vector(Cell.Utf8("a😀bx")),
        Vector(Cell.Null),
      ),
      input,
    )
    val _ = agreePaths(
      "select rpad('abc', 0, 'x'), rpad('abc', -2, 'x'), rpad('a😀b', 2, 'x') from t where id = 1",
      List(Vector(Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("a😀"))),
      input,
    )
  }

  "repeat" should "repeat from an int column, empty on a non-positive count, null on null" in {
    val _ = agreePaths(
      "select repeat(s, n) from t order by id",
      List(
        Vector(Cell.Utf8("abcabcabcabcabc")),
        Vector(Cell.Utf8("hellohello")),
        Vector(Cell.Utf8("")),
        Vector(Cell.Null),
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("héllohéllohéllohéllohéllo")),
        Vector(Cell.Utf8("a😀ba😀ba😀ba😀b")),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  "repeat" should "repeat from a bigint column" in {
    val _ = agreePaths(
      "select repeat(s, bn) from t order by id",
      List(
        Vector(Cell.Utf8("abcabcabcabcabc")),
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("abab")),
        Vector(Cell.Utf8("xyxyxy")),
        Vector(Cell.Utf8("héllohéllohéllohéllo")),
        Vector(Cell.Utf8("a😀ba😀ba😀ba😀ba😀b")),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  "reverse" should "reverse a column by grapheme cluster, including null" in {
    val _ = agreePaths(
      "select reverse(s) from t order by id",
      List(
        Vector(Cell.Utf8("cba")),
        Vector(Cell.Utf8("olleh")),
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("ba")),
        Vector(Cell.Utf8("yx")),
        Vector(Cell.Utf8("olléh")),
        Vector(Cell.Utf8("b😀a")),
        Vector(Cell.Null),
      ),
      input,
    )
  }

  "reverse" should "keep a combining mark with its base character" in {
    val _ = agreePaths(
      "select reverse('e' || chr(769)), reverse('ab' || chr(769)), reverse('a😀b') " +
        "from t where id = 1",
      List(Vector(Cell.Utf8("e\u0301"), Cell.Utf8("b\u0301a"), Cell.Utf8("b😀a"))),
      input,
    )
  }

  "lpad and rpad" should "fail on an empty pad, as DuckDB does" in {
    refusedAtCollect("select lpad('hi', 5, '') from t where id = 1", "LPAD", input)
    refusedAtCollect("select rpad('hi', 5, '') from t where id = 1", "RPAD", input)
  }
