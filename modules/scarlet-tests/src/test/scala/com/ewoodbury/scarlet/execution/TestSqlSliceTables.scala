package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * ASCII and CHR, LEFT and RIGHT, LPAD and RPAD, REPEAT, SPLIT_PART, SUBSTRING and SUBSTR. Each
 * expected row and each refusal is the one the old suite asserted. Optimize on, optimize off, and
 * the row path still agree. DuckDB stays an extra check where the old suite asked for one.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlSliceTables extends SqlStringFixture:

  "ascii and chr" should "read or emit a Unicode code point, including empty, emoji, and a null" in {
    val sql = "select k, ascii(w) as a, chr(n) as c from codes order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(65), Cell.Utf8("A")),
      Vector(Cell.Int32(2), Cell.Int32(0), Cell.Utf8("\u0000")),
      Vector(Cell.Int32(3), Cell.Int32(65), Cell.Utf8("\n")),
      Vector(Cell.Int32(4), Cell.Null, Cell.Utf8("A")),
      Vector(Cell.Int32(5), Cell.Int32(115), Cell.Utf8("ß")),
      Vector(Cell.Int32(6), Cell.Int32(128512), Cell.Utf8("\uD83D\uDE00")),
      Vector(Cell.Int32(7), Cell.Int32(101), Cell.Utf8("\uDBFF\uDFFF")),
      Vector(Cell.Int32(8), Cell.Int32(120), Cell.Null),
    )
    check(sql, expected, asciiCodes)
  }

  "a folded literal" should "ascii and chr in the select list" in {
    val sql =
      "select k, ascii('AB') as a, chr(128512) as e, ascii(NULL) as missing, chr(NULL) as none from codes"
    val (columnar, _) = rows(sql, asciiCodes, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3), row.lift(4)))
      .distinct shouldBe List(
      (Some(Cell.Int32(65)), Some(Cell.Utf8("\uD83D\uDE00")), Some(Cell.Null), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, asciiCodes, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind, the function, or an invalid code point" in {
    refusedAtCollect(
      "select ascii(k) from codes",
      "ascii of Int32 is not supported",
      asciiCodes ++ asciiLongs,
    )
    refusedAtCollect(
      "select chr(w) from codes",
      "chr of Utf8 is not supported",
      asciiCodes ++ asciiLongs,
    )
    refusedAtCollect(
      "select chr(b) from longs",
      "chr of Int64 is not supported",
      asciiCodes ++ asciiLongs,
    )
    refusedAtCollect(
      "select ascii(w, 1) from codes",
      "that function is not supported",
      asciiCodes ++ asciiLongs,
    )
    refusedAtCollect(
      "select chr(-1) from codes",
      "Invalid UTF8 Codepoint -1",
      asciiCodes ++ asciiLongs,
    )
    refusedAtCollect(
      "select chr(1114112) from codes",
      "Invalid UTF8 Codepoint 1114112",
      asciiCodes ++ asciiLongs,
    )
    refusedAtCollect(
      "select chr(55296) from codes",
      "Invalid UTF8 Codepoint 55296",
      asciiCodes ++ asciiLongs,
    )
  }

  private def asciiCodes: Map[String, Dataset[Row]] =
    Map(
      "codes" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("A", "", "AB", "", "straße", "\uD83D\uDE00", "e\u0301", "xy"),
            Array(true, true, true, false, true, true, true, true),
          ),
          WideInput.nullableInts(
            "n",
            Array(65, 0, 10, 65, 223, 128512, 1114111, 0),
            Array(true, true, true, true, true, true, true, false),
          ),
        ),
        2,
      ),
    )

  private def asciiLongs: Map[String, Dataset[Row]] =
    Map(
      "longs" -> DatasetPlans.ofColumns(
        Vector(WideInput.longs("b", Array(65L))),
        1,
      ),
    )

  "left and right" should "take a count from each end, including a negative and a null" in {
    val sql = "select k, left(w, n) as l, right(w, n) as r from ends order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("he"), Cell.Utf8("lo")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Utf8("hello"), Cell.Utf8("hello")),
      Vector(Cell.Int32(4), Cell.Utf8("hell"), Cell.Utf8("ello")),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(8), Cell.Utf8("str"), Cell.Utf8("aße")),
    )
    check(sql, expected, leftEnds)
  }

  "a long count" should "cut the same way as an int count" in {
    val sql = "select k, left(w, n) as l, right(w, n) as r from long_ends order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("he"), Cell.Utf8("lo")),
      Vector(Cell.Int32(2), Cell.Utf8("hell"), Cell.Utf8("ello")),
    )
    check(sql, expected, leftLongEnds)
  }

  "a folded literal" should "left and right in the select list" in {
    val sql =
      "select k, left('hello', 2) as l, right('hello', -1) as r, left('hello', NULL) as missing from ends"
    val (columnar, _) = rows(sql, leftEnds, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Utf8("he")), Some(Cell.Utf8("ello")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, leftEnds, Set.empty)) shouldBe true
  }

  "left a bad argument" should "name the kind or the function" in {
    refused("select left(k, 2) from ends", "left of Int32 is not supported", leftEnds)
    refused("select right(w, w) from ends", "right count of Utf8 is not supported", leftEnds)
    refused("select left(w) from ends", "that function is not supported", leftEnds)
  }

  private def leftEnds: Map[String, Dataset[Row]] =
    Map(
      "ends" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "hello", "hello", "hello", "", "hello", "", "straße"),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableInts(
            "n",
            Array(2, 0, 10, -1, 2, 0, 2, 3),
            Array(true, true, true, true, true, false, true, true),
          ),
        ),
        2,
      ),
    )

  private def leftLongEnds: Map[String, Dataset[Row]] =
    Map(
      "long_ends" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.strings("w", Array("hello", "hello")),
          WideInput.longs("n", Array(2L, -1L)),
        ),
        2,
      ),
    )

  "lpad and rpad" should "pad or truncate, including a non-positive width and a null" in {
    val sql = "select k, lpad(w, n, p) as l, rpad(w, n, p) as r from pads order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("xxxhi"), Cell.Utf8("hixxx")),
      Vector(Cell.Int32(2), Cell.Utf8("h"), Cell.Utf8("h")),
      Vector(Cell.Int32(3), Cell.Utf8("hel"), Cell.Utf8("hel")),
      Vector(Cell.Int32(4), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Null, Cell.Null),
      Vector(Cell.Int32(8), Cell.Null, Cell.Null),
      Vector(Cell.Int32(9), Cell.Utf8("ababhi"), Cell.Utf8("hiabab")),
      Vector(Cell.Int32(10), Cell.Utf8("..straße"), Cell.Utf8("straße..")),
      Vector(Cell.Int32(11), Cell.Utf8(".\u0065\u0301"), Cell.Utf8("\u0065\u0301.")),
      Vector(Cell.Int32(12), Cell.Utf8("..\uD83D\uDE00"), Cell.Utf8("\uD83D\uDE00..")),
    )
    check(sql, expected, padPads)
  }

  "an empty pad" should "leave a string that already meets the width" in {
    val sql = "select lpad('hello', 5, '') as l, lpad('hello', 3, '') as t from pads"
    val (columnar, _) = rows(sql, padPads, optimize = true)
    columnar
      .map(row => (row.lift(0), row.lift(1)))
      .distinct shouldBe List((Some(Cell.Utf8("hello")), Some(Cell.Utf8("hel"))))
    sameRows(columnar, DuckConformance.query(sql, padPads, Set.empty)) shouldBe true
  }

  "a folded literal" should "lpad and rpad in the select list" in {
    val sql =
      "select k, lpad('hi', 5, 'x') as l, rpad('hello', 3, 'x') as t, lpad('hi', NULL, 'x') as missing from pads"
    val (columnar, _) = rows(sql, padPads, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Utf8("xxxhi")), Some(Cell.Utf8("hel")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, padPads, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind, the count, the padding, or the function" in {
    refusedAtCollect(
      "select lpad(k, n, p) from pads",
      "lpad of Int32 is not supported",
      padPads ++ padLongPads,
    )
    refusedAtCollect(
      "select rpad(w, w, p) from pads",
      "rpad count of Utf8 is not supported",
      padPads ++ padLongPads,
    )
    refusedAtCollect(
      "select lpad(w, n) from pads",
      "that function is not supported",
      padPads ++ padLongPads,
    )
    refusedAtCollect(
      "select lpad(w, c, p) from long_pads",
      "lpad count of Int64 is not supported",
      padPads ++ padLongPads,
    )
    refusedAtCollect(
      "select lpad('hi', 5, '') from pads",
      "Insufficient padding in LPAD",
      padPads ++ padLongPads,
    )
    refusedAtCollect(
      "select rpad('hi', 5, '') from pads",
      "Insufficient padding in RPAD",
      padPads ++ padLongPads,
    )
  }

  private def padPads: Map[String, Dataset[Row]] =
    Map(
      "pads" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
          WideInput.nullableStrings(
            "w",
            Array(
              "hi",
              "hi",
              "hello",
              "hi",
              "hi",
              "",
              "hi",
              "hi",
              "hi",
              "straße",
              "e\u0301",
              "\uD83D\uDE00",
            ),
            Array(true, true, true, true, true, false, true, true, true, true, true, true),
          ),
          WideInput.nullableInts(
            "n",
            Array(5, 1, 3, 0, -1, 5, 0, 5, 6, 8, 3, 3),
            Array(true, true, true, true, true, true, false, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "p",
            Array("x", "x", "x", "x", "x", "x", "x", "", "ab", ".", ".", "."),
            Array(true, true, true, true, true, true, true, false, true, true, true, true),
          ),
        ),
        2,
      ),
    )

  private def padLongPads: Map[String, Dataset[Row]] =
    Map(
      "long_pads" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.strings("w", Array("hi")),
          WideInput.longs("c", Array(5L)),
          WideInput.strings("p", Array("x")),
        ),
        1,
      ),
    )

  "repeat" should "concatenate a count, including zero, a negative, and a null" in {
    val sql = "select k, repeat(w, n) as r from repeats order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("ababab")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Utf8("")),
      Vector(Cell.Int32(4), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Null),
      Vector(Cell.Int32(7), Cell.Utf8("ßß")),
      Vector(Cell.Int32(8), Cell.Utf8("hello")),
    )
    check(sql, expected, repeatRepeats)
  }

  "a long count" should "repeat the same way as an int count" in {
    val sql = "select k, repeat(w, n) as r from long_repeats order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("ababab")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
    )
    check(sql, expected, repeatLongRepeats)
  }

  "a folded literal" should "repeat in the select list" in {
    val sql =
      "select k, repeat('ab', 3) as r, repeat('ab', 0) as empty, repeat('ab', NULL) as missing from repeats"
    val (columnar, _) = rows(sql, repeatRepeats, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Utf8("ababab")), Some(Cell.Utf8("")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, repeatRepeats, Set.empty)) shouldBe true
  }

  "a bad argument" should "name the kind, the count, or the function" in {
    refusedAtCollect(
      "select repeat(k, 2) from repeats",
      "repeat of Int32 is not supported",
      repeatRepeats,
    )
    refusedAtCollect(
      "select repeat(w, w) from repeats",
      "repeat count of Utf8 is not supported",
      repeatRepeats,
    )
    refusedAtCollect(
      "select repeat(w) from repeats",
      "that function is not supported",
      repeatRepeats,
    )
    refusedAtCollect(
      "select repeat('ab', 2147483647) from repeats",
      "repeat count of 2147483647",
      repeatRepeats,
    )
  }

  private def repeatRepeats: Map[String, Dataset[Row]] =
    Map(
      "repeats" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("ab", "ab", "ab", "", "", "ab", "ß", "hello"),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableInts(
            "n",
            Array(3, 0, -1, 3, 2, 0, 2, 1),
            Array(true, true, true, true, true, false, true, true),
          ),
        ),
        2,
      ),
    )

  private def repeatLongRepeats: Map[String, Dataset[Row]] =
    Map(
      "long_repeats" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.strings("w", Array("ab", "ab")),
          WideInput.longs("n", Array(3L, -1L)),
        ),
        2,
      ),
    )

  "split_part" should "take a 1-based part, count from the end, and treat a missing or empty index as empty" in {
    val sql = "select k, split_part(w, d, n) as p from parts order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("a")),
      Vector(Cell.Int32(2), Cell.Utf8("b")),
      Vector(Cell.Int32(3), Cell.Utf8("c")),
      Vector(Cell.Int32(4), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8("")),
      Vector(Cell.Int32(6), Cell.Utf8("c")),
      Vector(Cell.Int32(7), Cell.Utf8("")),
      Vector(Cell.Int32(8), Cell.Utf8("")),
      Vector(Cell.Int32(9), Cell.Utf8("")),
      Vector(Cell.Int32(10), Cell.Utf8("a")),
      Vector(Cell.Int32(11), Cell.Utf8("")),
      Vector(Cell.Int32(12), Cell.Utf8("")),
      Vector(Cell.Int32(13), Cell.Utf8("b")),
      Vector(Cell.Int32(14), Cell.Utf8("\u0301")),
      Vector(Cell.Int32(15), Cell.Utf8("\uD83D\uDE00")),
      Vector(Cell.Int32(16), Cell.Null),
      Vector(Cell.Int32(17), Cell.Null),
      Vector(Cell.Int32(18), Cell.Null),
      Vector(Cell.Int32(19), Cell.Utf8("")),
      Vector(Cell.Int32(20), Cell.Utf8("stra")),
      Vector(Cell.Int32(21), Cell.Utf8("b")),
      Vector(Cell.Int32(22), Cell.Utf8("o")),
    )
    check(sql, expected, splitParts)
  }

  "a bigint index" should "select the same part as an int32 index, including a huge out-of-range value" in {
    val sql = "select k, split_part(w, d, b) as p from parts order by k"
    val (columnar, _) = rows(sql, splitParts, optimize = true)
    columnar shouldBe List(
      Vector(Cell.Int32(1), Cell.Utf8("a")),
      Vector(Cell.Int32(2), Cell.Utf8("b")),
      Vector(Cell.Int32(3), Cell.Utf8("c")),
      Vector(Cell.Int32(4), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8("")),
      Vector(Cell.Int32(6), Cell.Utf8("c")),
      Vector(Cell.Int32(7), Cell.Utf8("")),
      Vector(Cell.Int32(8), Cell.Utf8("")),
      Vector(Cell.Int32(9), Cell.Utf8("")),
      Vector(Cell.Int32(10), Cell.Utf8("a")),
      Vector(Cell.Int32(11), Cell.Utf8("")),
      Vector(Cell.Int32(12), Cell.Utf8("")),
      Vector(Cell.Int32(13), Cell.Utf8("b")),
      Vector(Cell.Int32(14), Cell.Utf8("\u0301")),
      Vector(Cell.Int32(15), Cell.Utf8("\uD83D\uDE00")),
      Vector(Cell.Int32(16), Cell.Null),
      Vector(Cell.Int32(17), Cell.Null),
      Vector(Cell.Int32(18), Cell.Null),
      Vector(Cell.Int32(19), Cell.Utf8("")),
      Vector(Cell.Int32(20), Cell.Utf8("stra")),
      Vector(Cell.Int32(21), Cell.Utf8("b")),
      Vector(Cell.Int32(22), Cell.Utf8("")),
    )
    sameRows(columnar, DuckConformance.query(sql, splitParts, Set.empty)) shouldBe true
  }

  "a folded literal" should "split_part in the select list" in {
    val sql =
      "select k, split_part('a-b-c', '-', 2) as mid, split_part('a-b-c', '-', -1) as last, split_part('abc', '', 1) as first, split_part('a-b', '-', NULL) as missing from parts"
    val (columnar, _) = rows(sql, splitParts, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3), row.lift(4)))
      .distinct shouldBe List(
      (Some(Cell.Utf8("b")), Some(Cell.Utf8("c")), Some(Cell.Utf8("a")), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, splitParts, Set.empty)) shouldBe true
  }

  "split a bad argument" should "name the kind or the function" in {
    refusedAtCollect(
      "select split_part(k, d, n) from parts",
      "split_part of Int32 is not supported",
      splitParts,
    )
    refusedAtCollect(
      "select split_part(w, k, n) from parts",
      "split_part of Int32 is not supported",
      splitParts,
    )
    refusedAtCollect("select split_part(w, d, 1.0) from parts", "split_part count of", splitParts)
    refusedAtCollect(
      "select split_part(w, d) from parts",
      "that function is not supported",
      splitParts,
    )
  }

  private def splitParts: Map[String, Dataset[Row]] =
    Map(
      "parts" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints(
            "k",
            Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22),
          ),
          WideInput.nullableStrings(
            "w",
            Array(
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a-b-c",
              "a--b",
              "aaa",
              "aaa",
              "-a-",
              "-a-",
              "abc",
              "e\u0301x",
              "\uD83D\uDE00x",
              "",
              "a-b",
              "a-b",
              "",
              "stra\u00dfe-x",
              "a||b||c",
              "hello",
            ),
            Array(
              true, true, true, true, true, true, true, true, true, true, true, true, true, true,
              true, false, true, true, true, true, true, true,
            ),
          ),
          WideInput.nullableStrings(
            "d",
            Array(
              "-",
              "-",
              "-",
              "-",
              "-",
              "-",
              "-",
              "-",
              "aa",
              "aa",
              "-",
              "-",
              "",
              "",
              "",
              "-",
              "",
              "-",
              "-",
              "\u00df",
              "||",
              "l",
            ),
            Array(
              true, true, true, true, true, true, true, true, true, true, true, true, true, true,
              true, true, false, true, true, true, true, true,
            ),
          ),
          WideInput.nullableInts(
            "n",
            Array(1, 2, 3, 4, 0, -1, -4, 2, 1, 2, 1, 3, 2, 2, 1, 1, 1, 0, 1, 1, 2, -1),
            Array(
              true, true, true, true, true, true, true, true, true, true, true, true, true, true,
              true, true, true, false, true, true, true, true,
            ),
          ),
          WideInput.nullableLongs(
            "b",
            Array(1L, 2L, 3L, 4L, 0L, -1L, -4L, 2L, 1L, 2L, 1L, 3L, 2L, 2L, 1L, 1L, 1L, 0L, 1L, 1L,
              2L, 10000000000L),
            Array(
              true, true, true, true, true, true, true, true, true, true, true, true, true, true,
              true, true, true, false, true, true, true, true,
            ),
          ),
        ),
        4,
      ),
    )

  "a column" should "keep the first two units, an empty string, and a null" in {
    val sql = "select id, phone, substring(phone from 1 for 2) from customer order by id"
    val tables = Map("customer" -> substringPhones())
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("12345"), Cell.Utf8("12")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Utf8("a")),
      Vector(Cell.Int32(5), Cell.Utf8("é"), Cell.Utf8("é")),
    )
    substringCells(sql, tables, columnar = true) shouldBe expected
    substringCells(sql, tables, columnar = false) shouldBe expected
  }

  "one code unit" should "split a combining character and keep a single-unit character" in {
    val sql = "select id, substring(phone from 1 for 1) from customer order by id"
    val tables = Map("customer" -> substringUnits())
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("e")),
      Vector(Cell.Int32(2), Cell.Utf8("é")),
    )
    substringCells(sql, tables, columnar = true) shouldBe expected
    substringCells(sql, tables, columnar = false) shouldBe expected
    val pair = "select substring(phone from 1 for 2) from customer"
    val both = List(Vector(Cell.Utf8("e\u0301")))
    substringCells(
      pair,
      Map("customer" -> substringOnePhone("e\u0301")),
      columnar = true,
    ) shouldBe both
    substringCells(
      pair,
      Map("customer" -> substringOnePhone("e\u0301")),
      columnar = false,
    ) shouldBe both
  }

  "a start past the end" should "be empty" in {
    val sql = "select substring(phone from 6 for 2) from customer"
    val tables = Map("customer" -> substringOnePhone("12345"))
    val expected = List(Vector(Cell.Utf8("")))
    substringCells(sql, tables, columnar = true) shouldBe expected
    substringCells(sql, tables, columnar = false) shouldBe expected
  }

  "a zero length" should "be empty" in {
    val sql = "select substring(phone from 1 for 0) from customer"
    val tables = Map("customer" -> substringOnePhone("12345"))
    val expected = List(Vector(Cell.Utf8("")))
    substringCells(sql, tables, columnar = true) shouldBe expected
    substringCells(sql, tables, columnar = false) shouldBe expected
  }

  "parentheses" should "unwrap literal bounds" in {
    val sql = "select substring(phone from (1) for (2)) from customer"
    val tables = Map("customer" -> substringOnePhone("12345"))
    val expected = List(Vector(Cell.Utf8("12")))
    substringCells(sql, tables, columnar = true) shouldBe expected
    substringCells(sql, tables, columnar = false) shouldBe expected
  }

  "a comma form" should "keep the same slice as the FROM / FOR form" in {
    val sql =
      "select id, substring(phone, 1, 2) as a, substr(phone, 1, 2) as b from customer order by id"
    val tables = Map("customer" -> substringPhones())
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("12"), Cell.Utf8("12")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("a"), Cell.Utf8("a")),
      Vector(Cell.Int32(5), Cell.Utf8("é"), Cell.Utf8("é")),
    )
    substringCells(sql, tables, columnar = true) shouldBe expected
    substringCells(sql, tables, columnar = false) shouldBe expected
  }

  "a missing length" should "return the rest of the string" in {
    val sql =
      """select id,
        |  substring(phone from 2) as from_start,
        |  substring(phone, 2) as comma,
        |  substr(phone, 2) as alias
        |from customer order by id""".stripMargin
    val tables = Map("customer" -> substringPhones())
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("2345"), Cell.Utf8("2345"), Cell.Utf8("2345")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("")),
    )
    substringCells(sql, tables, columnar = true) shouldBe expected
    substringCells(sql, tables, columnar = false) shouldBe expected
  }

  "a missing from with an extra bound" should "name the function" in {
    substringRefused("select substring(phone for 2, 3) from customer", "substring")
  }

  "a column bound" should "name the column" in {
    substringRefused("select substring(phone from id for 2) from customer", "a column")
  }

  "a start below 1" should "sit just before the first character" in {
    val sql = "select id, substring(phone from 0 for 2) as s from customer order by id"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("1")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("a")),
      Vector(Cell.Int32(5), Cell.Utf8("é")),
    )
    substringCells(sql, Map("customer" -> substringPhones()), columnar = true) shouldBe expected
    substringCells(sql, Map("customer" -> substringPhones()), columnar = false) shouldBe expected
  }

  "a negative length" should "take the range ending just before the start" in {
    val sql = "select id, substring(phone from 1 for -1) as s from customer order by id"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8("")),
    )
    substringCells(sql, Map("customer" -> substringPhones()), columnar = true) shouldBe expected
    substringCells(sql, Map("customer" -> substringPhones()), columnar = false) shouldBe expected
  }

  "an int column" should "name the kind" in {
    substringRefused(
      "select substring(id from 1 for 2) from customer",
      "substring of Int32 is not supported",
    )
    substringRefused("select substr(id, 1, 2) from customer", "substr of Int32 is not supported")
  }

  "a folded literal" should "slice in the select list" in {
    val sql = "select substring('hello', 2, 3) as s, substr('hello' from 2) as rest from customer"
    val tables = Map("customer" -> substringOnePhone("x"))
    val expected = List(Vector(Cell.Utf8("ell"), Cell.Utf8("ello")))
    substringCells(sql, tables, columnar = true) shouldBe expected
    substringCells(sql, tables, columnar = false) shouldBe expected
  }

  private def substringCells(
      sql: String,
      tables: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(rows) =>
        val shape = PhysicalPlanner.lower(rows.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        rows.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")

      case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def substringRefused(sql: String, node: String): Unit =
    refused(sql, node, Map("customer" -> substringPhones()))

  private def substringPhones(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5)),
        WideInput.nullableStrings(
          "phone",
          Array("12345", "", "", "a", "é"),
          Array(true, true, false, true, true),
        ),
      ),
      2,
    )

  private def substringUnits(): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2)),
        WideInput.strings("phone", Array("e\u0301", "é")),
      ),
      2,
    )

  private def substringOnePhone(phone: String): Dataset[Row] =
    DatasetPlans.ofColumns(Vector(WideInput.strings("phone", Array(phone))), 1)
