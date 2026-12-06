package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * UPPER, LOWER, and TRIM, CONCAT and ||, CONCAT_WS, REPLACE, REVERSE, TRANSLATE. Each expected row
 * and each refusal is the one the old suite asserted. Optimize on, optimize off, and the row path
 * still agree. DuckDB stays an extra check where the old suite asked for one.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlTextTables extends SqlStringFixture:

  "upper and lower" should "map a mixed string, an empty string, and a null" in {
    val sql = "select k, upper(w) as u, lower(w) as l from words order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("ABC"), Cell.Utf8("abc")),
      Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("STRA\u1e9eE"), Cell.Utf8("straße")),
    )
    check(sql, expected, stringTables)
  }

  "trim" should "drop spaces from both ends and keep a tab" in {
    val sql =
      """select k,
        |  trim(w) as t,
        |  ltrim(w) as lt,
        |  rtrim(w) as rt
        |from pads order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hi"), Cell.Utf8("hi  "), Cell.Utf8("  hi")),
      Vector(Cell.Int32(2), Cell.Utf8("\thi\t"), Cell.Utf8("\thi\t"), Cell.Utf8("\thi\t")),
      Vector(Cell.Int32(3), Cell.Utf8("hi"), Cell.Utf8("hi\u00a0"), Cell.Utf8("\u00a0hi")),
      Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Null),
    )
    check(sql, expected, stringTables)
  }

  "trim with a character list" should "drop those code points from the named ends" in {
    val sql =
      """select k,
        |  trim(w, 'xy') as t,
        |  ltrim(w, 'x') as lt,
        |  rtrim(w, 'y') as rt,
        |  trim(both 'x' from w) as bothx
        |from cuts order by k""".stripMargin
    val expected = List(
      Vector(
        Cell.Int32(1),
        Cell.Utf8("hi"),
        Cell.Utf8("hiyy"),
        Cell.Utf8("xxhi"),
        Cell.Utf8("hiyy"),
      ),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null, Cell.Null, Cell.Null),
    )
    check(sql, expected, stringTables)
  }

  "trim leading and trailing" should "keep the other end" in {
    val sql =
      """select k,
        |  trim(leading from w) as leading_end,
        |  trim(trailing from w) as trailing_end,
        |  trim(both from w) as both_ends
        |from pads order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hi  "), Cell.Utf8("  hi"), Cell.Utf8("hi")),
      Vector(Cell.Int32(2), Cell.Utf8("\thi\t"), Cell.Utf8("\thi\t"), Cell.Utf8("\thi\t")),
      Vector(Cell.Int32(3), Cell.Utf8("hi\u00a0"), Cell.Utf8("\u00a0hi"), Cell.Utf8("hi")),
      Vector(Cell.Int32(4), Cell.Null, Cell.Null, Cell.Null),
    )
    check(sql, expected, stringTables)
  }

  "a folded literal" should "upper and trim in the select list" in {
    val sql = "select k, upper('AbC') as u, trim('  hi  ') as t from words order by k"
    val (columnar, _) = rows(sql, stringWords, optimize = true)
    columnar.map(row => row.lift(1) -> row.lift(2)).distinct shouldBe List(
      (Some(Cell.Utf8("ABC")), Some(Cell.Utf8("hi"))),
    )
    sameRows(columnar, DuckConformance.query(sql, stringWords, Set.empty)) shouldBe true
  }

  "string an int column" should "name the kind" in {
    refused("select upper(k) from words", "upper of Int32 is not supported", stringTables)
    refused("select trim(k) from words", "trim of Int32 is not supported", stringTables)
  }

  private def stringTables: Map[String, DistCollection[WideRow]] =
    stringWords ++ stringPads ++ stringCuts

  private def stringWords: Map[String, DistCollection[WideRow]] =
    Map(
      "words" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableStrings(
            "w",
            Array("AbC", "", "", "straße"),
            Array(true, true, false, true),
          ),
        ),
        2,
      ),
    )

  private def stringPads: Map[String, DistCollection[WideRow]] =
    Map(
      "pads" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableStrings(
            "w",
            Array("  hi  ", "\thi\t", "\u00a0hi\u00a0", ""),
            Array(true, true, true, false),
          ),
        ),
        2,
      ),
    )

  private def stringCuts: Map[String, DistCollection[WideRow]] =
    Map(
      "cuts" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.nullableStrings("w", Array("xxhiyy", ""), Array(true, false)),
        ),
        1,
      ),
    )

  "||" should "join two strings and be null if either side is null" in {
    val sql = "select k, a || b as p, a || 'x' as ax from parts order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hithere"), Cell.Utf8("hix")),
      Vector(Cell.Int32(2), Cell.Null, Cell.Utf8("hix")),
      Vector(Cell.Int32(3), Cell.Null, Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("x"), Cell.Utf8("x")),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null),
    )
    check(sql, expected, concatParts)
  }

  "concat" should "skip a null argument and be empty when every argument is null" in {
    val sql =
      """select k,
        |  concat(a, b) as ab,
        |  concat(a, 'x') as ax,
        |  concat(a, b, '!') as tagged,
        |  concat(a) as just_a
        |from parts order by k""".stripMargin
    val expected = List(
      Vector(
        Cell.Int32(1),
        Cell.Utf8("hithere"),
        Cell.Utf8("hix"),
        Cell.Utf8("hithere!"),
        Cell.Utf8("hi"),
      ),
      Vector(Cell.Int32(2), Cell.Utf8("hi"), Cell.Utf8("hix"), Cell.Utf8("hi!"), Cell.Utf8("hi")),
      Vector(
        Cell.Int32(3),
        Cell.Utf8("there"),
        Cell.Utf8("x"),
        Cell.Utf8("there!"),
        Cell.Utf8(""),
      ),
      Vector(Cell.Int32(4), Cell.Utf8("x"), Cell.Utf8("x"), Cell.Utf8("x!"), Cell.Utf8("")),
      Vector(Cell.Int32(5), Cell.Utf8(""), Cell.Utf8("x"), Cell.Utf8("!"), Cell.Utf8("")),
    )
    check(sql, expected, concatParts)
  }

  "a folded literal" should "concat and pipe in the select list" in {
    val sql =
      """select k,
        |  'A' || 'B' as piped,
        |  concat('A', NULL, 'B') as skipped,
        |  concat(NULL, NULL) as empty,
        |  'A' || NULL as missing
        |from parts order by k""".stripMargin
    val (columnar, _) = rows(sql, concatParts, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3), row.lift(4)))
      .distinct shouldBe List(
      (Some(Cell.Utf8("AB")), Some(Cell.Utf8("AB")), Some(Cell.Utf8("")), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, concatParts, Set.empty)) shouldBe true
  }

  "concat an int column" should "name the kind" in {
    refused("select concat(k) from parts", "concat of Int32 is not supported", concatParts)
    refused("select k || a from parts", "|| of Int32 is not supported", concatParts)
    refused("select concat() from parts", "Function is not supported", concatParts)
  }

  private def concatParts: Map[String, DistCollection[WideRow]] =
    Map(
      "parts" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5)),
          WideInput.nullableStrings(
            "a",
            Array("hi", "hi", "", "", ""),
            Array(true, true, false, true, false),
          ),
          WideInput.nullableStrings(
            "b",
            Array("there", "", "there", "x", ""),
            Array(true, false, true, true, false),
          ),
        ),
        2,
      ),
    )

  "concat_ws" should "join present values with a separator and skip a null" in {
    val sql =
      """select k,
        |  concat_ws(s, a, b) as joined,
        |  concat_ws(s, a) as just_a,
        |  concat_ws(s, a, b, 'z') as tagged
        |from joined order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hi,there"), Cell.Utf8("hi"), Cell.Utf8("hi,there,z")),
      Vector(Cell.Int32(2), Cell.Utf8("hi"), Cell.Utf8("hi"), Cell.Utf8("hi,z")),
      Vector(Cell.Int32(3), Cell.Utf8("there"), Cell.Utf8(""), Cell.Utf8("there,z")),
      Vector(Cell.Int32(4), Cell.Utf8(""), Cell.Utf8(""), Cell.Utf8("z")),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Utf8("a::"), Cell.Utf8("a"), Cell.Utf8("a::::z")),
      Vector(Cell.Int32(7), Cell.Utf8("xz"), Cell.Utf8("x"), Cell.Utf8("xzz")),
      Vector(Cell.Int32(8), Cell.Utf8(",z"), Cell.Utf8(""), Cell.Utf8(",z,z")),
    )
    check(sql, expected, concatWsJoined)
  }

  "a folded literal" should "concat_ws in the select list" in {
    val sql =
      "select k, concat_ws(',', 'a', 'b', NULL, 'c', '') as folded, concat_ws(NULL, a, b) as missing from joined"
    val (columnar, _) = rows(sql, concatWsJoined, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2)))
      .distinct shouldBe List((Some(Cell.Utf8("a,b,c,")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, concatWsJoined, Set.empty)) shouldBe true
  }

  "concatWs a bad argument" should "name the kind or the function" in {
    refusedAtCollect("select concat_ws() from joined", "Function is not supported", concatWsJoined)
    refusedAtCollect(
      "select concat_ws(s) from joined",
      "Function is not supported",
      concatWsJoined,
    )
    refusedAtCollect(
      "select concat_ws(k, a, b) from joined",
      "concat_ws of Int32 is not supported",
      concatWsJoined,
    )
    refusedAtCollect(
      "select concat_ws(s, k, b) from joined",
      "concat_ws of Int32 is not supported",
      concatWsJoined,
    )
  }

  private def concatWsJoined: Map[String, DistCollection[WideRow]] =
    Map(
      "joined" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "s",
            Array(",", ",", ",", ",", "", "::", "", ","),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableStrings(
            "a",
            Array("hi", "hi", "", "", "hi", "a", "x", ""),
            Array(true, true, false, false, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "b",
            Array("there", "", "there", "", "there", "", "z", "z"),
            Array(true, false, true, false, true, true, true, true),
          ),
        ),
        2,
      ),
    )

  "replace" should "substitute a search, including empty, overlapping, and a null" in {
    val sql = "select k, replace(w, f, t) as r from subs order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("heLLo")),
      Vector(Cell.Int32(2), Cell.Utf8("heLo")),
      Vector(Cell.Int32(3), Cell.Utf8("hello")),
      Vector(Cell.Int32(4), Cell.Utf8("hello")),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Null),
      Vector(Cell.Int32(7), Cell.Null),
      Vector(Cell.Int32(8), Cell.Utf8("strasse")),
      Vector(Cell.Int32(9), Cell.Utf8("ba")),
      Vector(Cell.Int32(10), Cell.Utf8("ccc")),
    )
    check(sql, expected, replaceSubs)
  }

  "a folded literal" should "replace in the select list" in {
    val sql =
      "select k, replace('hello', 'll', 'L') as r, replace('hello', '', 'X') as empty, replace('hello', NULL, 'x') as missing from subs"
    val (columnar, _) = rows(sql, replaceSubs, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Utf8("heLo")), Some(Cell.Utf8("hello")), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, replaceSubs, Set.empty)) shouldBe true
  }

  "replace a bad argument" should "name the kind or the function" in {
    refused("select replace(k, f, t) from subs", "replace of Int32 is not supported", replaceSubs)
    refused("select replace(w, k, t) from subs", "replace of Int32 is not supported", replaceSubs)
    refused("select replace(w, f) from subs", "Function is not supported", replaceSubs)
    refused("select replace(w) from subs", "Function is not supported", replaceSubs)
  }

  private def replaceSubs: Map[String, DistCollection[WideRow]] =
    Map(
      "subs" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)),
          WideInput.nullableStrings(
            "w",
            Array(
              "hello",
              "hello",
              "hello",
              "hello",
              "",
              "hello",
              "hello",
              "straße",
              "aaa",
              "ababab",
            ),
            Array(true, true, true, true, false, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "f",
            Array("l", "ll", "", "z", "l", "", "l", "ß", "aa", "ab"),
            Array(true, true, true, true, true, false, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "t",
            Array("L", "L", "X", "x", "L", "L", "", "ss", "b", "c"),
            Array(true, true, true, true, true, true, false, true, true, true),
          ),
        ),
        2,
      ),
    )

  "reverse" should "reverse a string, including empty, a combining mark, and a null" in {
    val sql = "select k, reverse(w) as r from flipped order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("olleh")),
      Vector(Cell.Int32(2), Cell.Utf8("")),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Utf8("eßarts")),
      Vector(Cell.Int32(5), Cell.Utf8("e\u0301")),
      Vector(Cell.Int32(6), Cell.Utf8("ba\u0301")),
    )
    check(sql, expected, reverseFlipped)
  }

  "a folded literal" should "reverse in the select list" in {
    val sql =
      "select k, reverse('hello') as r, reverse('e\u0301') as combining, reverse(NULL) as missing from flipped"
    val (columnar, _) = rows(sql, reverseFlipped, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List(
      (Some(Cell.Utf8("olleh")), Some(Cell.Utf8("e\u0301")), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, reverseFlipped, Set.empty)) shouldBe true
  }

  "reverse a bad argument" should "name the kind or the function" in {
    refused("select reverse(k) from flipped", "reverse of Int32 is not supported", reverseFlipped)
    refused("select reverse(w, w) from flipped", "Function is not supported", reverseFlipped)
  }

  private def reverseFlipped: Map[String, DistCollection[WideRow]] =
    Map(
      "flipped" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "", "", "straße", "e\u0301", "a\u0301b"),
            Array(true, true, false, true, true, true),
          ),
        ),
        2,
      ),
    )

  "translate" should "map code points, including a shorter to, a first-wins from, and a null" in {
    val sql = "select k, translate(w, f, t) as r from maps order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hXYYo")),
      Vector(Cell.Int32(2), Cell.Utf8("hXo")),
      Vector(Cell.Int32(3), Cell.Utf8("hXYYo")),
      Vector(Cell.Int32(4), Cell.Utf8("hello")),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Null),
      Vector(Cell.Int32(7), Cell.Null),
      Vector(Cell.Int32(8), Cell.Utf8("strase")),
      Vector(Cell.Int32(9), Cell.Utf8("e!x")),
      Vector(Cell.Int32(10), Cell.Utf8("XXX")),
      Vector(Cell.Int32(11), Cell.Utf8("Yx")),
      Vector(Cell.Int32(12), Cell.Utf8("heXXo")),
    )
    check(sql, expected, translateMaps)
  }

  "a folded literal" should "translate in the select list" in {
    val sql =
      "select k, translate('hello', 'el', 'XY') as r, translate('hello', '', 'X') as empty, translate('hello', NULL, 'x') as missing from maps"
    val (columnar, _) = rows(sql, translateMaps, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List(
      (Some(Cell.Utf8("hXYYo")), Some(Cell.Utf8("hello")), Some(Cell.Null)),
    )
    sameRows(columnar, DuckConformance.query(sql, translateMaps, Set.empty)) shouldBe true
  }

  "translate a bad argument" should "name the kind or the function" in {
    refused(
      "select translate(k, f, t) from maps",
      "translate of Int32 is not supported",
      translateMaps,
    )
    refused(
      "select translate(w, k, t) from maps",
      "translate of Int32 is not supported",
      translateMaps,
    )
    refused("select translate(w, f) from maps", "Function is not supported", translateMaps)
    refused("select translate(w) from maps", "Function is not supported", translateMaps)
  }

  private def translateMaps: Map[String, DistCollection[WideRow]] =
    Map(
      "maps" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
          WideInput.nullableStrings(
            "w",
            Array(
              "hello",
              "hello",
              "hello",
              "hello",
              "",
              "hello",
              "hello",
              "straße",
              "e\u0301x",
              "aaa",
              "\uD83D\uDE00x",
              "hello",
            ),
            Array(true, true, true, true, false, true, true, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "f",
            Array("el", "el", "el", "", "el", "", "el", "ß", "\u0301", "aa", "\uD83D\uDE00", "ll"),
            Array(true, true, true, true, true, false, true, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "t",
            Array("XY", "X", "XYZ", "X", "XY", "XY", "", "ss", "!", "XY", "Y", "XY"),
            Array(true, true, true, true, true, true, false, true, true, true, true, true),
          ),
        ),
        2,
      ),
    )
