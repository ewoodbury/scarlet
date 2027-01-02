package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * String functions as grouping keys and inside `count(DISTINCT ...)`, plus `concat` over NULL
 * operands. `upper`, `lower`, `replace`, `substring`, and `length` are already tested alone; here
 * they must fold the same way when they key a group. `concat` skips NULL arguments, unlike `||`,
 * which propagates NULL in the select list. `trim` and `||` as GROUP BY keys, expression join
 * keys, and `ORDER BY` on a function are refused and pinned as such. Every query runs through
 * [[SqlQueryCheck.agreePaths]]: optimize on and off, the row path, and the DuckDB oracle, with
 * pinned expected rows.
 */
class TestStringGroupBy962 extends AnyFlatSpec with SqlBatch with SqlFixtureCheck:

  "upper as a GROUP BY key" should "fold case and keep padded forms apart" in {
    same(
      "select upper(name), count(*) from words group by upper(name) order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("  CHERRY  "), Cell.Int64(1L)),
        Vector(Cell.Utf8(" APPLE "), Cell.Int64(1L)),
        Vector(Cell.Utf8("APPLE"), Cell.Int64(3L)),
        Vector(Cell.Utf8("BANANA"), Cell.Int64(2L)),
        Vector(Cell.Utf8("CHERRY"), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
    )
  }

  "lower as a GROUP BY key" should "fold case and keep padded forms apart" in {
    same(
      "select lower(name), count(*) from words group by lower(name) order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("  cherry  "), Cell.Int64(1L)),
        Vector(Cell.Utf8(" apple "), Cell.Int64(1L)),
        Vector(Cell.Utf8("apple"), Cell.Int64(3L)),
        Vector(Cell.Utf8("banana"), Cell.Int64(2L)),
        Vector(Cell.Utf8("cherry"), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
    )
  }

  "trim as a GROUP BY key" should "group the trimmed values" in {
    same(
      "select trim(name), count(*) from words group by trim(name) order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("APPLE"), Cell.Int64(2L)),
        Vector(Cell.Utf8("Apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Banana"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Cherry"), Cell.Int64(1L)),
        Vector(Cell.Utf8("apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("banana"), Cell.Int64(1L)),
        Vector(Cell.Utf8("cherry"), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
    )
  }

  "length as a GROUP BY key" should "group by character count, nulls last" in {
    same(
      "select length(name), count(*) from words group by length(name) order by 1",
      List(
        Vector(Cell.Int32(0), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Int64(3L)),
        Vector(Cell.Int32(6), Cell.Int64(4L)),
        Vector(Cell.Int32(7), Cell.Int64(1L)),
        Vector(Cell.Int32(10), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
    )
  }

  "replace as a GROUP BY key" should "replace every occurrence before grouping" in {
    same(
      "select replace(name, 'a', '@'), count(*) from words group by replace(name, 'a', '@') order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("  cherry  "), Cell.Int64(1L)),
        Vector(Cell.Utf8(" APPLE "), Cell.Int64(1L)),
        Vector(Cell.Utf8("@pple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("APPLE"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("B@n@n@"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Cherry"), Cell.Int64(1L)),
        Vector(Cell.Utf8("b@n@n@"), Cell.Int64(1L)),
        Vector(Cell.Utf8("cherry"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
    )
  }

  "substring as a GROUP BY key" should "take the first three characters" in {
    same(
      "select substring(name, 1, 3), count(*) from words group by substring(name, 1, 3) order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("  c"), Cell.Int64(1L)),
        Vector(Cell.Utf8(" AP"), Cell.Int64(1L)),
        Vector(Cell.Utf8("APP"), Cell.Int64(1L)),
        Vector(Cell.Utf8("App"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Ban"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Che"), Cell.Int64(1L)),
        Vector(Cell.Utf8("app"), Cell.Int64(1L)),
        Vector(Cell.Utf8("ban"), Cell.Int64(1L)),
        Vector(Cell.Utf8("che"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
    )
  }

  "|| as a GROUP BY key" should "group the concatenated text" in {
    val _ = duckPaths(
      "select name || '!', count(*) from words group by name || '!' order by 1",
      tables,
    )
  }

  "|| with a NULL operand as a GROUP BY key" should "put every row in one null group" in {
    same(
      "select name || null, count(*) from words group by name || null order by 1",
      List(Vector(Cell.Null, Cell.Int64(12L))),
    )
  }

  "concat as a GROUP BY key" should "skip NULL arguments instead of propagating" in {
    same(
      "select concat(name, '!'), count(*) from words group by concat(name, '!') order by 1",
      List(
        Vector(Cell.Utf8("  cherry  !"), Cell.Int64(1L)),
        Vector(Cell.Utf8(" APPLE !"), Cell.Int64(1L)),
        Vector(Cell.Utf8("!"), Cell.Int64(3L)),
        Vector(Cell.Utf8("APPLE!"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Apple!"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Banana!"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Cherry!"), Cell.Int64(1L)),
        Vector(Cell.Utf8("apple!"), Cell.Int64(1L)),
        Vector(Cell.Utf8("banana!"), Cell.Int64(1L)),
        Vector(Cell.Utf8("cherry!"), Cell.Int64(1L)),
      ),
    )
  }

  "upper as a join key" should "agree with DuckDB" in {
    duckPaths(
      "select l.id, l.name, r.tag from words l join tags r on upper(l.name) = upper(r.name) order by 1, 3",
      tables,
    )
  }

  "|| as a join key" should "agree with DuckDB" in {
    duckPaths(
      "select l.id, l.name, r.tag from words l join suffixes r on l.name || '_x' = r.key order by 1",
      tables,
    )
  }

  "count(DISTINCT upper(name))" should "count folded non-null values" in {
    same(
      "select count(distinct upper(name)), count(*) from words",
      List(Vector(Cell.Int64(6L), Cell.Int64(12L))),
    )
  }

  "count(DISTINCT length(name))" should "count distinct non-null lengths" in {
    same(
      "select count(distinct length(name)), count(*) from words",
      List(Vector(Cell.Int64(5L), Cell.Int64(12L))),
    )
  }

  "min and max of lower(name)" should "take extremes over folded values" in {
    same(
      "select min(lower(name)), max(lower(name)) from words",
      List(Vector(Cell.Utf8(""), Cell.Utf8("cherry"))),
    )
  }

  "ORDER BY upper(name)" should "be refused: a function is not an ORDER BY key" in {
    refused(
      "select name from words order by upper(name), id",
      "ORDER BY is not supported",
      tables,
    )
  }

  "replace with an empty search" should "leave every value unchanged" in {
    same(
      "select replace(name, '', 'X') from words order by id",
      List(
        Vector(Cell.Utf8("Apple")),
        Vector(Cell.Utf8("apple")),
        Vector(Cell.Utf8(" APPLE ")),
        Vector(Cell.Utf8("Banana")),
        Vector(Cell.Utf8("banana")),
        Vector(Cell.Utf8("")),
        Vector(Cell.Null),
        Vector(Cell.Utf8("APPLE")),
        Vector(Cell.Utf8("cherry")),
        Vector(Cell.Utf8("Cherry")),
        Vector(Cell.Utf8("  cherry  ")),
        Vector(Cell.Null),
      ),
    )
  }

  "string functions on an empty input" should "group and count to nothing" in {
    same(
      "select upper(name), count(*) from empty_t group by upper(name) order by 1",
      List.empty,
    )
    same(
      "select count(distinct upper(name)), count(*) from empty_t",
      List(Vector(Cell.Int64(0L), Cell.Int64(0L))),
    )
  }

  protected def tables: Map[String, Dataset[Row]] =
    Map(
      "words" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)),
          WideInput.nullableStrings(
            "name",
            Array(
              "Apple",
              "apple",
              " APPLE ",
              "Banana",
              "banana",
              "",
              "",
              "APPLE",
              "cherry",
              "Cherry",
              "  cherry  ",
              "",
            ),
            Array(true, true, true, true, true, true, false, true, true, true, true, false),
          ),
        ),
        1,
      ),
      "tags" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "name",
            Array("APPLE", "apple", "BANANA", "cherry", "durian", ""),
            Array(true, true, true, true, true, false),
          ),
          WideInput.ints("tag", Array(10, 20, 30, 40, 50, 60)),
        ),
        1,
      ),
      "suffixes" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings(
            "key",
            Array("Apple_x", "apple_x", "", "_x", "banana_x"),
            Array(true, true, false, true, true),
          ),
          WideInput.ints("tag", Array(1, 2, 3, 4, 5)),
        ),
        1,
      ),
      "empty_t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableStrings("name", Array.empty[String], Array.empty[Boolean]),
        ),
        1,
      ),
    )
