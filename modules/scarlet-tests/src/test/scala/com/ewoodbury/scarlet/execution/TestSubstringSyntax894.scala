package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.*

/**
 * Assignment 894: the `SUBSTR` alias and the `SUBSTRING(s FROM a [FOR b])` syntax, verified
 * against the DuckDB oracle on every path, including nulls, unicode, and negative bounds.
 */
final class TestSubstringSyntax894 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "substr" should "accept the alias in comma form" in {
    val _ = agreePaths(
      "select substr('hello', 2), substr('hello', 2, 2) from nums where k = 1",
      List(Vector(Cell.Utf8("ello"), Cell.Utf8("el"))),
      nums,
    )
  }

  "substring" should "accept FROM without FOR and FROM with FOR" in {
    val _ = agreePaths(
      "select substring('hello' from 2), substring('hello' from 2 for 2), " +
        "substring('hello' from 2 for 99) from nums where k = 1",
      List(Vector(Cell.Utf8("ello"), Cell.Utf8("el"), Cell.Utf8("ello"))),
      nums,
    )
  }

  it should "accept FOR without FROM, starting at 1" in {
    val _ = agreePaths(
      "select substring('hello' for 2) from nums where k = 1",
      List(Vector(Cell.Utf8("he"))),
      nums,
    )
  }

  it should "count negative starts from the end and negative lengths backwards" in {
    val _ = agreePaths(
      "select substring('hello' from -2), substring('hello' from -2 for 1), " +
        "substring('hello' from 0 for 3), substring('hello' from 2 for -1), " +
        "substring('hello' from 3 for -1), substring('hello' from 99) from nums where k = 1",
      List(
        Vector(
          Cell.Utf8("lo"),
          Cell.Utf8("l"),
          Cell.Utf8("he"),
          Cell.Utf8("h"),
          Cell.Utf8("e"),
          Cell.Utf8(""),
        ),
      ),
      nums,
    )
  }

  it should "be null on a null source, start, or length" in {
    val _ = agreePaths(
      "select substr(null, 2, 2), substr('hello', null, 2), substr('hello', 2, null) " +
        "from nums where k = 1",
      List(Vector(Cell.Null, Cell.Null, Cell.Null)),
      nums,
    )
  }

  it should "count UTF-16 units on unicode input" in {
    val _ = agreePaths(
      "select substring('héllo' from 2 for 2) from nums where k = 1",
      List(Vector(Cell.Utf8("él"))),
      nums,
    )
  }
