package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1041: string functions (`SUBSTRING`, `LENGTH`, `UPPER`/`LOWER`, `TRIM`,
 * `CONCAT`/`||`, `REPLACE`, `LIKE`) combined with joins, filters, grouping and ordering, against
 * the DuckDB oracle through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and
 * the DuckDB oracle). Empty strings, NULLs, duplicates, and non-ASCII text are included. `length`
 * returns Int32 in Scarlet where DuckDB returns Int64, so one `samePaths` check pins Int32. A
 * `LIKE` on a function result, a join key built from string functions, and ORDER BY on a
 * string-function expression are refused by name and pinned with `refused`, with DuckDB's expected
 * rows in the comments.
 */
final class TestStringFunctionsCombined1041 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "a" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6)),
        WideInput.nullableStrings(
          "s",
          Array("  Hello  ", "hello world", "", "CAFÉ", "x", ""),
          Array(true, true, true, true, true, false),
        ),
        WideInput.ints("v", Array(10, 20, 30, 40, 50, 60)),
      ),
      1,
    ),
    "b" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 7)),
        WideInput.strings("t", Array("HELLO", "world", "café", "zzz")),
        WideInput.ints("n", Array(1, 2, 3, 4)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.strings("s", Array.empty[String]),
      ),
      1,
    ),
  )

  "trim over upper" should "match DuckDB" in {
    val _ = agreePaths(
      "select k, trim(upper(s)) from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("HELLO")),
        Vector(Cell.Int32(2), Cell.Utf8("HELLO WORLD")),
        Vector(Cell.Int32(3), Cell.Utf8("")),
        Vector(Cell.Int32(4), Cell.Utf8("CAFÉ")),
        Vector(Cell.Int32(5), Cell.Utf8("X")),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "length" should "keep NULLs null and empty strings zero" in {
    // DuckDB returns Int64 lengths; Scarlet returns Int32.
    val (rows, _) = samePaths("select k, length(s) from a order by k", tables)
    rows shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(9)),
      Vector(Cell.Int32(2), Cell.Int32(11)),
      Vector(Cell.Int32(3), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(4)),
      Vector(Cell.Int32(5), Cell.Int32(1)),
      Vector(Cell.Int32(6), Cell.Null),
    )
  }

  "substring" should "take a positive start and length" in {
    val _ = agreePaths(
      "select k, substring(s, 1, 3) from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("  H")),
        Vector(Cell.Int32(2), Cell.Utf8("hel")),
        Vector(Cell.Int32(3), Cell.Utf8("")),
        Vector(Cell.Int32(4), Cell.Utf8("CAF")),
        Vector(Cell.Int32(5), Cell.Utf8("x")),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "substring" should "take a negative start from the end" in {
    val _ = agreePaths(
      "select k, substring(s, -3) from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("o  ")),
        Vector(Cell.Int32(2), Cell.Utf8("rld")),
        Vector(Cell.Int32(3), Cell.Utf8("")),
        Vector(Cell.Int32(4), Cell.Utf8("AFÉ")),
        Vector(Cell.Int32(5), Cell.Utf8("x")),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "concat" should "skip NULLs like DuckDB" in {
    val _ = agreePaths(
      "select k, concat(s, '!') from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("  Hello  !")),
        Vector(Cell.Int32(2), Cell.Utf8("hello world!")),
        Vector(Cell.Int32(3), Cell.Utf8("!")),
        Vector(Cell.Int32(4), Cell.Utf8("CAFÉ!")),
        Vector(Cell.Int32(5), Cell.Utf8("x!")),
        Vector(Cell.Int32(6), Cell.Utf8("!")),
      ),
      tables,
    )
  }

  "concat with ||" should "propagate NULL like DuckDB" in {
    val _ = agreePaths(
      "select k, s || '!' from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("  Hello  !")),
        Vector(Cell.Int32(2), Cell.Utf8("hello world!")),
        Vector(Cell.Int32(3), Cell.Utf8("!")),
        Vector(Cell.Int32(4), Cell.Utf8("CAFÉ!")),
        Vector(Cell.Int32(5), Cell.Utf8("x!")),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "concat with an empty string" should "keep the value" in {
    val _ = agreePaths(
      "select k, concat(s, '') from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("  Hello  ")),
        Vector(Cell.Int32(2), Cell.Utf8("hello world")),
        Vector(Cell.Int32(3), Cell.Utf8("")),
        Vector(Cell.Int32(4), Cell.Utf8("CAFÉ")),
        Vector(Cell.Int32(5), Cell.Utf8("x")),
        Vector(Cell.Int32(6), Cell.Utf8("")),
      ),
      tables,
    )
  }

  "replace" should "replace every occurrence" in {
    val _ = agreePaths(
      "select k, replace(s, 'o', '0') from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("  Hell0  ")),
        Vector(Cell.Int32(2), Cell.Utf8("hell0 w0rld")),
        Vector(Cell.Int32(3), Cell.Utf8("")),
        Vector(Cell.Int32(4), Cell.Utf8("CAFÉ")),
        Vector(Cell.Int32(5), Cell.Utf8("x")),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "replace" should "keep NULLs null" in {
    val _ = agreePaths(
      "select k, replace(s, 'x', 'y') from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("  Hello  ")),
        Vector(Cell.Int32(2), Cell.Utf8("hello world")),
        Vector(Cell.Int32(3), Cell.Utf8("")),
        Vector(Cell.Int32(4), Cell.Utf8("CAFÉ")),
        Vector(Cell.Int32(5), Cell.Utf8("y")),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "trim" should "strip surrounding spaces" in {
    val _ = agreePaths(
      "select k, trim(s) from a order by k",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("Hello")),
        Vector(Cell.Int32(2), Cell.Utf8("hello world")),
        Vector(Cell.Int32(3), Cell.Utf8("")),
        Vector(Cell.Int32(4), Cell.Utf8("CAFÉ")),
        Vector(Cell.Int32(5), Cell.Utf8("x")),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  "LIKE" should "match with a leading and trailing wildcard" in {
    val _ = agreePaths(
      "select k from a where s like '%o%' order by k",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
      ),
      tables,
    )
  }

  "LIKE" should "match with an underscore wildcard" in {
    val _ = agreePaths(
      "select k from a where s like '_ello%' order by k",
      List(
        Vector(Cell.Int32(2)),
      ),
      tables,
    )
  }

  "LIKE on upper" should "be refused by name" in {
    // DuckDB returns (2,).
    refused(
      "select k from a where upper(s) like 'HELLO%' order by k",
      "a string is not supported",
      tables,
    )
  }

  "GROUP BY upper" should "group case-insensitively after upper" in {
    val _ = agreePaths(
      "select upper(s), count(*) from a group by upper(s) order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1)),
        Vector(Cell.Utf8("  HELLO  "), Cell.Int64(1)),
        Vector(Cell.Utf8("CAFÉ"), Cell.Int64(1)),
        Vector(Cell.Utf8("HELLO WORLD"), Cell.Int64(1)),
        Vector(Cell.Utf8("X"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "GROUP BY substring" should "group by the first character" in {
    val _ = agreePaths(
      "select substring(s, 1, 1), count(*) from a group by substring(s, 1, 1) order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1)),
        Vector(Cell.Utf8(" "), Cell.Int64(1)),
        Vector(Cell.Utf8("C"), Cell.Int64(1)),
        Vector(Cell.Utf8("h"), Cell.Int64(1)),
        Vector(Cell.Utf8("x"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "WHERE length and GROUP BY upper" should "filter and group together" in {
    val _ = agreePaths(
      "select upper(s), count(*) from a where length(s) > 3 group by upper(s) having count(*) >= 1 order by 1",
      List(
        Vector(Cell.Utf8("  HELLO  "), Cell.Int64(1)),
        Vector(Cell.Utf8("CAFÉ"), Cell.Int64(1)),
        Vector(Cell.Utf8("HELLO WORLD"), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "upper and lower" should "handle non-ASCII text" in {
    val _ = agreePaths(
      "select k, upper(s), lower(s) from a where s = 'CAFÉ'",
      List(Vector(Cell.Int32(4), Cell.Utf8("CAFÉ"), Cell.Utf8("café"))),
      tables,
    )
  }

  "an empty input" should "publish nothing" in {
    val _ = agreePaths("select k, length(s) from empty order by k", List.empty, tables)
  }

  "a join on string functions" should "be refused by name" in {
    // DuckDB returns (1, 1), (4, 3).
    refused(
      "select a.k, b.k from a join b on trim(lower(a.s)) = lower(b.t) order by a.k, b.k",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "ORDER BY length" should "be refused by name" in {
    /* DuckDB returns (3, ''), (5, 'x'), (4, 'CAFÉ'), (1, ' Hello '), (2, 'hello world'), (6,
     * null). */
    refused("select k, s from a order by length(s), k", "ORDER BY is not supported", tables)
  }

  "ORDER BY upper" should "be refused by name" in {
    /* DuckDB returns (3, ''), (1, ' Hello '), (4, 'CAFÉ'), (2, 'hello world'), (5, 'x'), (6,
     * null). */
    refused("select k, s from a order by upper(s), k", "ORDER BY is not supported", tables)
  }
