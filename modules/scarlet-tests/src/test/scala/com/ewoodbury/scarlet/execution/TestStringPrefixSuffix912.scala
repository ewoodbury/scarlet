package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.*

final class TestStringPrefixSuffix912 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "left and right" should "match DuckDB for counts at and past the ends" in {
    val _ = agreePaths(
      "select left('hello', 2), left('hello', 0), left('hello', 99), left('hello', -2), " +
        "left('hello', -99), left('', 2), left('hello', -1), " +
        "right('hello', 2), right('hello', 0), right('hello', 99), right('hello', -2), " +
        "right('hello', -99), right('', 2) from nums where k = 1",
      List(
        Vector(
          Cell.Utf8("he"),
          Cell.Utf8(""),
          Cell.Utf8("hello"),
          Cell.Utf8("hel"),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8("hell"),
          Cell.Utf8("lo"),
          Cell.Utf8(""),
          Cell.Utf8("hello"),
          Cell.Utf8("llo"),
          Cell.Utf8(""),
          Cell.Utf8(""),
        ),
      ),
      nums,
    )
  }

  "left and right" should "count code points, not UTF-16 units" in {
    val _ = agreePaths(
      "select left('héllo😀x', 2), left('héllo😀x', 5), left('héllo😀x', 6), " +
        "right('héllo😀x', 2), right('héllo😀x', 3), right('héllo😀x', -1) from nums where k = 1",
      List(
        Vector(
          Cell.Utf8("hé"),
          Cell.Utf8("héllo"),
          Cell.Utf8("héllo😀"),
          Cell.Utf8("😀x"),
          Cell.Utf8("o😀x"),
          Cell.Utf8("éllo😀x"),
        ),
      ),
      nums,
    )
  }

  "left and right" should "take a bigint count and a null count" in {
    val _ = agreePaths(
      "select left('hello', 2::bigint), left('hello', 2147483648::bigint), " +
        "left('hello', cast(null as bigint)), right('hello', cast(null as int)) from nums where k = 1",
      List(Vector(Cell.Utf8("he"), Cell.Utf8("hello"), Cell.Null, Cell.Null)),
      nums,
    )
  }

  "starts_with, ends_with, and contains" should "match DuckDB on empty and whole needles" in {
    val _ = agreePaths(
      "select starts_with('hello', 'he'), starts_with('hello', ''), starts_with('', ''), " +
        "starts_with('hello', 'hello'), starts_with('hello', 'helloo'), " +
        "ends_with('hello', 'lo'), ends_with('hello', ''), ends_with('', ''), " +
        "ends_with('hello', 'hello'), contains('hello', 'ell'), contains('hello', ''), " +
        "contains('', ''), contains('hello', 'x') from nums where k = 1",
      List(
        Vector(
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(false),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(true),
          Cell.Bool(false),
        ),
      ),
      nums,
    )
  }

  "starts_with, ends_with, and contains" should "match DuckDB on multi-byte text" in {
    val _ = agreePaths(
      "select starts_with('héllo', 'hé'), contains('héllo', 'é'), ends_with('héllo', 'llo'), " +
        "starts_with('héllo😀x', 'héllo😀'), ends_with('héllo😀x', '😀x'), " +
        "contains('héllo😀x', 'llo😀') from nums where k = 1",
      List(Vector(Cell.Bool(true), Cell.Bool(true), Cell.Bool(true), Cell.Bool(true), Cell.Bool(true), Cell.Bool(true))),
      nums,
    )
  }

  "prefix and suffix" should "match DuckDB as aliases" in {
    val _ = agreePaths(
      "select prefix('hello', 'he'), suffix('hello', 'lo') from nums where k = 1",
      List(Vector(Cell.Bool(true), Cell.Bool(true))),
      nums,
    )
  }

  "null inputs" should "stay null on every path" in {
    val _ = agreePaths(
      "select left(cast(null as varchar), 2), right(cast(null as varchar), 2), " +
        "starts_with(cast(null as varchar), 'a'), contains('abc', cast(null as varchar)) " +
        "from nums where k = 1",
      List(Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null)),
      nums,
    )
  }

  "wrong kinds" should "be refused with the function named" in {
    refused("select left('hello', 2.0) from nums where k = 1", "left count of Decimal(2,1)", nums)
    refused("select left(42, 2) from nums where k = 1", "left of Int32", nums)
    refused("select left('hello', '2') from nums where k = 1", "left count of Utf8", nums)
    refused("select starts_with('hello', 1) from nums where k = 1", "starts_with of Int32", nums)
  }
