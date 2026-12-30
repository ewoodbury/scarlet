package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 958: LIKE/ILIKE with escapes inside CASE and filters, against the DuckDB oracle.
 * `%`, `_`, empty patterns and NULL operands, in WHERE with AND/OR/NOT, in CASE arms, and as a
 * GROUP BY key expression. Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on
 * and off, the row path, and the DuckDB oracle). ESCAPE is refused by name, as before.
 */
final class TestLikeCaseDifferential958 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "books" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings(
          "title",
          Array("alpha", "alpine", "beta", "other", "a_b", "100%", "", "A%z", "x", "z"),
          Array(true, true, true, true, true, true, true, true, true, false),
        ),
      ),
      1,
    ),
  )

  "like" should "match a prefix case-sensitively" in {
    val _ = agreePaths(
      "select title from books where title like 'a%' order by title",
      List(Vector(Cell.Utf8("a_b")), Vector(Cell.Utf8("alpha")), Vector(Cell.Utf8("alpine"))),
      tables,
    )
  }

  "ilike" should "match a prefix case-insensitively" in {
    val _ = agreePaths(
      "select title from books where title ilike 'a%' order by title",
      List(
        Vector(Cell.Utf8("A%z")),
        Vector(Cell.Utf8("a_b")),
        Vector(Cell.Utf8("alpha")),
        Vector(Cell.Utf8("alpine")),
      ),
      tables,
    )
  }

  "like" should "treat underscore as one arbitrary character" in {
    val _ = agreePaths(
      "select title from books where title like 'a_b' order by title",
      List(Vector(Cell.Utf8("a_b"))),
      tables,
    )
  }

  "like" should "treat percent as any suffix, including a literal percent" in {
    val _ = agreePaths(
      "select title from books where title like '100%' order by title",
      List(Vector(Cell.Utf8("100%"))),
      tables,
    )
  }

  "not like" should "drop the prefix and keep the null row out" in {
    val _ = agreePaths(
      "select title from books where title not like 'a%' order by title",
      List(
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("100%")),
        Vector(Cell.Utf8("A%z")),
        Vector(Cell.Utf8("beta")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("x")),
      ),
      tables,
    )
  }

  "like" should "combine with or in the filter" in {
    val _ = agreePaths(
      "select title from books where title like 'a%' or title like 'b%' order by title",
      List(
        Vector(Cell.Utf8("a_b")),
        Vector(Cell.Utf8("alpha")),
        Vector(Cell.Utf8("alpine")),
        Vector(Cell.Utf8("beta")),
      ),
      tables,
    )
  }

  "not" should "negate a disjunction of likes" in {
    val _ = agreePaths(
      "select title from books where not (title like 'a%' or title like 'b%') order by title",
      List(
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("100%")),
        Vector(Cell.Utf8("A%z")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("x")),
      ),
      tables,
    )
  }

  "and" should "require both patterns on the same title" in {
    val _ = agreePaths(
      "select title from books where title like 'a%' and title like '%a' order by title",
      List(Vector(Cell.Utf8("alpha"))),
      tables,
    )
  }

  "like" should "match only the empty string with the empty pattern" in {
    val _ = agreePaths(
      "select title from books where title like '' order by title",
      List(Vector(Cell.Utf8(""))),
      tables,
    )
  }

  "case" should "classify titles by like arms" in {
    val _ = agreePaths(
      "select case when title like 'a%' then 'A' when title like 'b%' then 'B' " +
        "else 'other' end as kind from books order by title",
      List(
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("A")),
        Vector(Cell.Utf8("A")),
        Vector(Cell.Utf8("A")),
        Vector(Cell.Utf8("B")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("other")),
        Vector(Cell.Utf8("other")),
      ),
      tables,
    )
  }

  "case" should "keep a null title in the else arm" in {
    val _ = agreePaths(
      "select case when title like 'a%' then 'A' else 'other' end as kind, title " +
        "from books where title is null order by title",
      List(Vector(Cell.Utf8("other"), Cell.Null)),
      tables,
    )
  }

  "group by" should "refuse a bare like predicate as the grouping key" in {
    // DuckDB returns (true, 3), (false, 6), (null, 1). SqlConvert.arithmeticKey
    // only admits arithmetic keys, so the bare predicate is refused by name;
    // recorded in Results.
    refused(
      "select title like 'a%' as k, count(*) as n from books group by k order by k",
      "LIKE is not supported",
      tables,
    )
  }

  "group by" should "count by a case over like arms" in {
    val _ = agreePaths(
      "select case when title like 'a%' then 'A' when title like 'b%' then 'B' " +
        "else 'other' end as kind, count(*) as n from books group by kind order by kind",
      List(
        Vector(Cell.Utf8("A"), Cell.Int64(3L)),
        Vector(Cell.Utf8("B"), Cell.Int64(1L)),
        Vector(Cell.Utf8("other"), Cell.Int64(6L)),
      ),
      tables,
    )
  }

  "ilike" should "classify inside a case with not" in {
    val _ = agreePaths(
      "select case when title ilike 'a%' then 'A' when not title like 'a%' then 'not-A' " +
        "else 'other' end as kind from books order by title",
      List(
        Vector(Cell.Utf8("not-A")),
        Vector(Cell.Utf8("not-A")),
        Vector(Cell.Utf8("A")),
        Vector(Cell.Utf8("A")),
        Vector(Cell.Utf8("A")),
        Vector(Cell.Utf8("A")),
        Vector(Cell.Utf8("not-A")),
        Vector(Cell.Utf8("not-A")),
        Vector(Cell.Utf8("not-A")),
        Vector(Cell.Utf8("other")),
      ),
      tables,
    )
  }

  "escape" should "be refused by name" in {
    refused("select title from books where title like 'a!%' escape '!'", "LIKE", tables)
    refused("select title from books where title ilike 'a!%' escape '!'", "LIKE", tables)
    refused(
      "select case when title like 'a!%' escape '!' then 'A' else 'other' end from books",
      "LIKE",
      tables,
    )
  }
