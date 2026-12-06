package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * CONTAINS, ILIKE, STARTS_WITH and ENDS_WITH, POSITION, STRPOS, and INSTR. Each expected row and
 * each refusal is the one the old suite asserted. Optimize on, optimize off, and the row path
 * still agree. DuckDB stays an extra check where the old suite asked for one.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestSqlMatchTables extends SqlStringFixture:

  "contains" should "match a substring, including empty, a null, and a literal wildcard" in {
    val sql = "select k, contains(w, n) as c from haystacks order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Bool(true)),
      Vector(Cell.Int32(4), Cell.Bool(true)),
      Vector(Cell.Int32(5), Cell.Bool(false)),
      Vector(Cell.Int32(6), Cell.Null),
      Vector(Cell.Int32(7), Cell.Null),
      Vector(Cell.Int32(8), Cell.Bool(true)),
      Vector(Cell.Int32(9), Cell.Bool(true)),
      Vector(Cell.Int32(10), Cell.Bool(false)),
      Vector(Cell.Int32(11), Cell.Bool(true)),
    )
    check(sql, expected, containsHaystacks)
  }

  "a folded literal" should "contains in the select list" in {
    val sql =
      "select k, contains('hello', 'ell') as hit, contains('hello', 'EL') as miss from haystacks"
    val (columnar, _) = rows(sql, containsHaystacks, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2)))
      .distinct shouldBe List((Some(Cell.Bool(true)), Some(Cell.Bool(false))))
    sameRows(columnar, DuckConformance.query(sql, containsHaystacks, Set.empty)) shouldBe true
  }

  "a null value" should "be null without asking DuckDB to bind a bare NULL needle" in {
    val sql = "select k, contains(w, NULL) as c from haystacks order by k"
    val (columnar, _) = rows(sql, containsHaystacks, optimize = true)
    val (plain, _) = rows(sql, containsHaystacks, optimize = false)
    val (rowPath, _) = rows(sql, containsHaystacks, optimize = true, columnar = false)
    columnar.forall(row => row.lift(1).contains(Cell.Null)) shouldBe true
    columnar shouldBe plain
    columnar shouldBe rowPath
  }

  it should "be null for a typed CAST(NULL AS VARCHAR) needle, matching DuckDB" in {
    val sql =
      "select k, contains(w, cast(null as varchar)) as c, " +
        "contains(cast(null as varchar), 'a') as d from haystacks order by k"
    val expected = (1 to 11).toList.map(k => Vector(Cell.Int32(k), Cell.Null, Cell.Null))
    check(sql, expected, containsHaystacks)
  }

  "a filter" should "keep the rows that contain the pattern" in {
    val sql = "select k, w from haystacks where contains(w, 'ell') order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hello")),
      Vector(Cell.Int32(2), Cell.Utf8("hello")),
      Vector(Cell.Int32(3), Cell.Utf8("hello")),
      Vector(Cell.Int32(4), Cell.Utf8("hello")),
      Vector(Cell.Int32(5), Cell.Utf8("hello")),
      Vector(Cell.Int32(7), Cell.Utf8("hello")),
      Vector(Cell.Int32(10), Cell.Utf8("hello")),
    )
    check(sql, expected, containsHaystacks)
  }

  "contains a bad argument" should "name the kind or the function" in {
    refused(
      "select contains(k, n) from haystacks",
      "contains of Int32 is not supported",
      containsHaystacks,
    )
    refused(
      "select contains(w, k) from haystacks",
      "contains of Int32 is not supported",
      containsHaystacks,
    )
    refused("select contains(w) from haystacks", "Function is not supported", containsHaystacks)
  }

  private def containsHaystacks: Map[String, DistCollection[WideRow]] =
    Map(
      "haystacks" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)),
          WideInput.nullableStrings(
            "w",
            Array(
              "hello",
              "hello",
              "hello",
              "hello",
              "hello",
              "",
              "hello",
              "straße",
              "e\u0301x",
              "hello",
              "\uD83D\uDE00x",
            ),
            Array(true, true, true, true, true, false, true, true, true, true, true),
          ),
          WideInput.nullableStrings(
            "n",
            Array(
              "ell",
              "EL",
              "",
              "hello",
              "hello!",
              "ell",
              "",
              "ß",
              "\u0301",
              "%ll",
              "\uD83D\uDE00",
            ),
            Array(true, true, true, true, true, true, false, true, true, true, true),
          ),
        ),
        2,
      ),
    )

  "ilike" should "match a mixed-case string and keep a null unknown" in {
    val sql = "select k, w ilike 'a%' as ok from words order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Bool(false)),
    )
    check(sql, expected, ilikeTables)
  }

  "not ilike" should "be the unlike compare after lowering" in {
    val sql = "select k, w not ilike 'A%' as ok from words order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(true)),
      Vector(Cell.Int32(3), Cell.Null),
      Vector(Cell.Int32(4), Cell.Bool(true)),
    )
    check(sql, expected, ilikeTables)
  }

  "ilike" should "use TextRule lower so ß and İ agree with DuckDB" in {
    val sql =
      """select k,
        |  w ilike 'STRASSE' as ss,
        |  w ilike 'STRAẞE' as capital,
        |  w ilike 'i' as dotted,
        |  w ilike 'SS' as letters
        |from glyphs order by k""".stripMargin
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(false), Cell.Bool(true), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(2), Cell.Bool(false), Cell.Bool(false), Cell.Bool(true), Cell.Bool(false)),
      Vector(
        Cell.Int32(3),
        Cell.Bool(false),
        Cell.Bool(false),
        Cell.Bool(false),
        Cell.Bool(false),
      ),
      Vector(Cell.Int32(4), Cell.Bool(false), Cell.Bool(true), Cell.Bool(false), Cell.Bool(false)),
    )
    check(sql, expected, ilikeTables)
  }

  "or of ilike" should "keep either pattern" in {
    val sql = "select k, w from words where w ilike 'a%' or w ilike '%C' order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("AbC")),
    )
    check(sql, expected, ilikeTables)
  }

  "a folded literal" should "ilike in the select list" in {
    val sql = "select k, 'Straße' ilike 'STRAẞE' as ok, 'a' ilike NULL as missing from words"
    val (columnar, _) = rows(sql, ilikeWords, optimize = true)
    columnar
      .map(row => row.lift(1) -> row.lift(2))
      .distinct shouldBe List((Some(Cell.Bool(true)), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, ilikeWords, Set.empty)) shouldBe true
  }

  "an int column" should "name the kind" in {
    refused("select k ilike '1' from words", "ilike of Int32 is not supported", ilikeTables)
  }

  private def ilikeTables: Map[String, DistCollection[WideRow]] = ilikeWords ++ ilikeGlyphs

  private def ilikeWords: Map[String, DistCollection[WideRow]] =
    Map(
      "words" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableStrings(
            "w",
            Array("AbC", "xyz", "", "straße"),
            Array(true, true, false, true),
          ),
        ),
        2,
      ),
    )

  private def ilikeGlyphs: Map[String, DistCollection[WideRow]] =
    Map(
      "glyphs" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.strings("w", Array("Straße", "İ", "ß", "STRAẞE")),
        ),
        2,
      ),
    )

  "starts_with and ends_with" should "match a prefix or a suffix, including empty, a null, and a literal wildcard" in {
    val sql =
      "select k, starts_with(w, p) as s, ends_with(w, f) as e from affixes order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(4), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(8), Cell.Bool(false), Cell.Bool(false)),
    )
    check(sql, expected, startsAffixes)
  }

  "prefix and suffix" should "match the same rows as starts_with and ends_with" in {
    val sql =
      "select k, prefix(w, p) as s, suffix(w, f) as e from affixes order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(2), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(3), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(4), Cell.Bool(false), Cell.Bool(false)),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Bool(true), Cell.Bool(true)),
      Vector(Cell.Int32(8), Cell.Bool(false), Cell.Bool(false)),
    )
    check(sql, expected, startsAffixes)
  }

  "a folded literal" should "start and end in the select list" in {
    val sql =
      "select k, starts_with('hello', 'he') as s, ends_with('hello', 'LO') as e, starts_with('hello', NULL) as missing from affixes"
    val (columnar, _) = rows(sql, startsAffixes, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Bool(true)), Some(Cell.Bool(false)), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, startsAffixes, Set.empty)) shouldBe true
  }

  "a filter" should "keep the rows that start with the pattern" in {
    val sql = "select k, w from affixes where starts_with(w, 'he') order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hello")),
      Vector(Cell.Int32(2), Cell.Utf8("hello")),
      Vector(Cell.Int32(3), Cell.Utf8("hello")),
      Vector(Cell.Int32(4), Cell.Utf8("hello")),
      Vector(Cell.Int32(6), Cell.Utf8("hello")),
      Vector(Cell.Int32(8), Cell.Utf8("hello")),
    )
    check(sql, expected, startsAffixes)
  }

  "starts a bad argument" should "name the kind or the function" in {
    refused(
      "select starts_with(k, p) from affixes",
      "starts_with of Int32 is not supported",
      startsAffixes,
    )
    refused(
      "select ends_with(w, k) from affixes",
      "ends_with of Int32 is not supported",
      startsAffixes,
    )
    refused("select starts_with(w) from affixes", "Function is not supported", startsAffixes)
    refused("select startswith(w, p) from affixes", "Function is not supported", startsAffixes)
    refused("select endswith(w, f) from affixes", "Function is not supported", startsAffixes)
  }

  private def startsAffixes: Map[String, DistCollection[WideRow]] =
    Map(
      "affixes" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "hello", "hello", "hello", "", "hello", "straße", "hello"),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableStrings(
            "p",
            Array("he", "HE", "", "hello!", "he", "", "str", "%he"),
            Array(true, true, true, true, true, false, true, true),
          ),
          WideInput.nullableStrings(
            "f",
            Array("lo", "LO", "", "xhello", "lo", "", "ße", "lo_"),
            Array(true, true, true, true, true, false, true, true),
          ),
        ),
        2,
      ),
    )

  "position, strpos, and instr" should "find a needle, including empty, a miss, and a null" in {
    val sql =
      "select k, position(n in w) as p, strpos(w, n) as s, instr(w, n) as i from finds order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(3), Cell.Int32(3), Cell.Int32(3)),
      Vector(Cell.Int32(2), Cell.Int32(1), Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(3), Cell.Int32(0), Cell.Int32(0), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(0), Cell.Int32(0), Cell.Int32(0)),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Null, Cell.Null, Cell.Null),
      Vector(Cell.Int32(7), Cell.Int32(5), Cell.Int32(5), Cell.Int32(5)),
      Vector(Cell.Int32(8), Cell.Int32(1), Cell.Int32(1), Cell.Int32(1)),
    )
    check(sql, expected, positionFinds)
  }

  "a folded literal" should "position in the select list" in {
    val sql =
      "select k, position('ll' in 'hello') as p, strpos('hello', '') as empty, position(NULL in 'hello') as missing from finds"
    val (columnar, _) = rows(sql, positionFinds, optimize = true)
    columnar
      .map(row => (row.lift(1), row.lift(2), row.lift(3)))
      .distinct shouldBe List((Some(Cell.Int32(3)), Some(Cell.Int32(1)), Some(Cell.Null)))
    sameRows(columnar, DuckConformance.query(sql, positionFinds, Set.empty)) shouldBe true
  }

  "a filter" should "keep the rows where the needle is present" in {
    val sql = "select k, w from finds where position(n in w) > 0 order by k"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Utf8("hello")),
      Vector(Cell.Int32(2), Cell.Utf8("hello")),
      Vector(Cell.Int32(7), Cell.Utf8("straße")),
      Vector(Cell.Int32(8), Cell.Utf8("hello")),
    )
    check(sql, expected, positionFinds)
  }

  "position a bad argument" should "name the kind or the function" in {
    refused("select position(n, w) from finds", "Function is not supported", positionFinds)
    refused(
      "select position(k in w) from finds",
      "position of Int32 is not supported",
      positionFinds,
    )
    refused("select strpos(w, k) from finds", "strpos of Int32 is not supported", positionFinds)
    refused("select instr(w) from finds", "Function is not supported", positionFinds)
    refused("select locate(n, w) from finds", "Function is not supported", positionFinds)
  }

  private def positionFinds: Map[String, DistCollection[WideRow]] =
    Map(
      "finds" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "hello", "hello", "hello", "", "hello", "straße", "hello"),
            Array(true, true, true, true, false, true, true, true),
          ),
          WideInput.nullableStrings(
            "n",
            Array("ll", "", "z", "HE", "h", "", "ß", "hello"),
            Array(true, true, true, true, true, false, true, true),
          ),
        ),
        2,
      ),
    )
