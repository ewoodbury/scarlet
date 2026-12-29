package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.*

/**
 * Assignment 882: DuckDB differential for the string functions on empty, unicode, and null input,
 * with negative or zero counts. Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on
 * and off, the row path, and the DuckDB oracle). `STRPOS` keeps Scarlet's Int32 kind; the oracle
 * compares positions by value.
 */
final class TestStringEdgeDifferential882 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "lpad" should "pad, truncate, and null on a null input" in {
    val _ = agreePaths(
      "select lpad('hi', 5, 'ab'), lpad('hello', 3, 'x'), lpad('hi', 0, 'x'), " +
        "lpad('hi', -1, 'x'), lpad('', 3, 'x'), lpad(null, 3, 'x') from nums where k = 1",
      List(
        Vector(
          Cell.Utf8("abahi"),
          Cell.Utf8("hel"),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8("xxx"),
          Cell.Null,
        ),
      ),
      nums,
    )
  }

  "rpad" should "pad, truncate, and null on a null input" in {
    val _ = agreePaths(
      "select rpad('hi', 5, 'ab'), rpad('hello', 3, 'x'), rpad('', 2, '0'), rpad(null, 2, '0') " +
        "from nums where k = 1",
      List(Vector(Cell.Utf8("hiaba"), Cell.Utf8("hel"), Cell.Utf8("00"), Cell.Null)),
      nums,
    )
  }

  "replace" should "replace non-overlapping, ignore an empty needle, and null on a null argument" in {
    val _ = agreePaths(
      "select replace('aaa', 'aa', 'b'), replace('hello', '', 'x'), replace('', 'a', 'b'), " +
        "replace('hello', null, 'x'), replace(null, 'a', 'b'), replace('héllo', 'é', 'e') " +
        "from nums where k = 1",
      List(
        Vector(
          Cell.Utf8("ba"),
          Cell.Utf8("hello"),
          Cell.Utf8(""),
          Cell.Null,
          Cell.Null,
          Cell.Utf8("hello"),
        ),
      ),
      nums,
    )
  }

  "reverse" should "reverse by grapheme cluster, including empty and null" in {
    val _ = agreePaths(
      "select reverse('abc'), reverse(''), reverse('héllo'), reverse('a😀b'), reverse(null) " +
        "from nums where k = 1",
      List(
        Vector(Cell.Utf8("cba"), Cell.Utf8(""), Cell.Utf8("olléh"), Cell.Utf8("b😀a"), Cell.Null),
      ),
      nums,
    )
  }

  "left" should "take from the start, drop from the end on a negative count, and null on null" in {
    val _ = agreePaths(
      "select left('héllo', 2), left('hello', -1), left('hello', 0), left('', 1), " +
        "left('hello', 99), left(null, 2) from nums where k = 1",
      List(
        Vector(
          Cell.Utf8("hé"),
          Cell.Utf8("hell"),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8("hello"),
          Cell.Null,
        ),
      ),
      nums,
    )
  }

  "right" should "take from the end, drop from the start on a negative count, and null on null" in {
    val _ = agreePaths(
      "select right('héllo', 2), right('hello', -1), right('hello', 0), right('', 1), " +
        "right(null, 2) from nums where k = 1",
      List(Vector(Cell.Utf8("lo"), Cell.Utf8("ello"), Cell.Utf8(""), Cell.Utf8(""), Cell.Null)),
      nums,
    )
  }

  "split_part" should "index from either end and return empty for a missing part" in {
    val _ = agreePaths(
      "select split_part('a,b,c', ',', 2), split_part('a,b,c', ',', -1), " +
        "split_part('a,b,c', ',', 0), split_part('a,b,c', ',', 9), split_part('', ',', 1), " +
        "split_part('abc', ',', 1), split_part(null, ',', 1) from nums where k = 1",
      List(
        Vector(
          Cell.Utf8("b"),
          Cell.Utf8("c"),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8("abc"),
          Cell.Null,
        ),
      ),
      nums,
    )
  }

  "repeat" should "repeat, be empty on a non-positive count, and null on a null input" in {
    val _ = agreePaths(
      "select repeat('ab', 3), repeat('ab', 0), repeat('ab', -1), repeat('', 3), " +
        "repeat(null, 2), repeat('é', 2) from nums where k = 1",
      List(
        Vector(
          Cell.Utf8("ababab"),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Null,
          Cell.Utf8("éé"),
        ),
      ),
      nums,
    )
  }

  "trim, ltrim, and rtrim" should "drop spaces and listed code points, and null on null" in {
    val _ = agreePaths(
      "select trim('  hi  '), trim(''), trim('xyhixy', 'xy'), trim('  hi  ', ''), trim(null), " +
        "trim('  hi  ', null), ltrim('  hi', ' '), ltrim('xyhixy', 'xy'), rtrim('hi  ', ' ') " +
        "from nums where k = 1",
      List(
        Vector(
          Cell.Utf8("hi"),
          Cell.Utf8(""),
          Cell.Utf8("hi"),
          Cell.Utf8("  hi  "),
          Cell.Null,
          Cell.Null,
          Cell.Utf8("hi"),
          Cell.Utf8("hixy"),
          Cell.Utf8("hi"),
        ),
      ),
      nums,
    )
  }

  "strpos" should "find the first position, be zero when absent, and null on a null argument" in {
    val _ = agreePaths(
      "select strpos('hello', 'l'), strpos('hello', 'z'), strpos('', 'a'), strpos('héllo', 'l'), " +
        "strpos(null, 'a'), strpos('hello', null) from nums where k = 1",
      List(
        Vector(Cell.Int32(3), Cell.Int32(0), Cell.Int32(0), Cell.Int32(3), Cell.Null, Cell.Null),
      ),
      nums,
    )
  }
