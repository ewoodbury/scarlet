package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1124: `UPPER`, `LOWER`, `TRIM`, `LTRIM` and `RTRIM` over leading and trailing spaces,
 * tabs, empty strings, NULLs and non-ASCII letters, as plain projections, grouping keys,
 * `count(DISTINCT ...)` inputs and `HAVING` keys. `TRIM` strips spaces only, not tabs, in both
 * engines. `upper`/`lower`/`ltrim` group correctly; `trim` as a grouping key, any function as a
 * join key, a function in a filter, and `ORDER BY` on a function are refused by name, as is a
 * plain string join key. Every agreeing query runs through [[SqlQueryCheck.agreePaths]] against
 * the DuckDB oracle; upper/lower as plain grouping keys are also covered by 962.
 */
final class TestCaseTrimFunctions1124 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10), Array.fill(10)(true)),
        WideInput.nullableStrings(
          "s",
          Array(
            "  Apple  ",
            "apple",
            "\tBanana\t",
            "BANANA",
            "  ",
            "",
            "Café",
            "CAFÉ",
            "apple",
            "unused",
          ),
          Array(true, true, true, true, true, true, true, true, true, false),
        ),
      ),
      2,
    ),
    "keys" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array(1, 2, 3), Array.fill(3)(true)),
        WideInput.nullableStrings("k", Array("APPLE", "BANANA", "CAFE"), Array.fill(3)(true)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("id", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("s", Array.empty[String], Array.empty[Boolean]),
      ),
      1,
    ),
  )

  private def agree(sql: String, expected: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, expected, tables)

  private def pair(id: Int, value: Cell): Vector[Cell] = Vector(Cell.Int32(id), value)

  private def ids(values: List[Cell]): List[Vector[Cell]] =
    (1 to values.size).toList.zip(values).map { case (id, value) => pair(id, value) }

  "upper" should "fold case, keep padding and map non-ASCII" in {
    agree(
      "select id, upper(s) from t order by id",
      ids(
        List(
          Cell.Utf8("  APPLE  "),
          Cell.Utf8("APPLE"),
          Cell.Utf8("\tBANANA\t"),
          Cell.Utf8("BANANA"),
          Cell.Utf8("  "),
          Cell.Utf8(""),
          Cell.Utf8("CAFÉ"),
          Cell.Utf8("CAFÉ"),
          Cell.Utf8("APPLE"),
          Cell.Null,
        ),
      ),
    )
    agree(
      "select id, lower(s) from t where id in (7, 8) order by id",
      List(pair(7, Cell.Utf8("café")), pair(8, Cell.Utf8("café"))),
    )
  }

  "lower" should "fold case, keep padding and map non-ASCII" in {
    agree(
      "select id, lower(s) from t order by id",
      ids(
        List(
          Cell.Utf8("  apple  "),
          Cell.Utf8("apple"),
          Cell.Utf8("\tbanana\t"),
          Cell.Utf8("banana"),
          Cell.Utf8("  "),
          Cell.Utf8(""),
          Cell.Utf8("café"),
          Cell.Utf8("café"),
          Cell.Utf8("apple"),
          Cell.Null,
        ),
      ),
    )
  }

  "trim" should "strip spaces only, not tabs" in {
    agree(
      "select id, trim(s) from t order by id",
      ids(
        List(
          Cell.Utf8("Apple"),
          Cell.Utf8("apple"),
          Cell.Utf8("\tBanana\t"),
          Cell.Utf8("BANANA"),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8("Café"),
          Cell.Utf8("CAFÉ"),
          Cell.Utf8("apple"),
          Cell.Null,
        ),
      ),
    )
  }

  "ltrim and rtrim" should "strip one side only" in {
    agree(
      "select id, ltrim(s) from t order by id",
      ids(
        List(
          Cell.Utf8("Apple  "),
          Cell.Utf8("apple"),
          Cell.Utf8("\tBanana\t"),
          Cell.Utf8("BANANA"),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8("Café"),
          Cell.Utf8("CAFÉ"),
          Cell.Utf8("apple"),
          Cell.Null,
        ),
      ),
    )
    agree(
      "select id, rtrim(s) from t order by id",
      ids(
        List(
          Cell.Utf8("  Apple"),
          Cell.Utf8("apple"),
          Cell.Utf8("\tBanana\t"),
          Cell.Utf8("BANANA"),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8("Café"),
          Cell.Utf8("CAFÉ"),
          Cell.Utf8("apple"),
          Cell.Null,
        ),
      ),
    )
  }

  "trim with a character set" should "strip those characters from both ends" in {
    agree(
      "select id, trim('ab' from s) from t order by id",
      ids(
        List(
          Cell.Utf8("  Apple  "),
          Cell.Utf8("pple"),
          Cell.Utf8("\tBanana\t"),
          Cell.Utf8("BANANA"),
          Cell.Utf8("  "),
          Cell.Utf8(""),
          Cell.Utf8("Café"),
          Cell.Utf8("CAFÉ"),
          Cell.Utf8("pple"),
          Cell.Null,
        ),
      ),
    )
    agree(
      "select id, ltrim(s, 'ab') from t order by id",
      ids(
        List(
          Cell.Utf8("  Apple  "),
          Cell.Utf8("pple"),
          Cell.Utf8("\tBanana\t"),
          Cell.Utf8("BANANA"),
          Cell.Utf8("  "),
          Cell.Utf8(""),
          Cell.Utf8("Café"),
          Cell.Utf8("CAFÉ"),
          Cell.Utf8("pple"),
          Cell.Null,
        ),
      ),
    )
  }

  "upper of trim" should "compose in the select list" in {
    agree(
      "select id, upper(trim(s)) from t order by id",
      ids(
        List(
          Cell.Utf8("APPLE"),
          Cell.Utf8("APPLE"),
          Cell.Utf8("\tBANANA\t"),
          Cell.Utf8("BANANA"),
          Cell.Utf8(""),
          Cell.Utf8(""),
          Cell.Utf8("CAFÉ"),
          Cell.Utf8("CAFÉ"),
          Cell.Utf8("APPLE"),
          Cell.Null,
        ),
      ),
    )
    agree(
      "select upper(s) from t order by 1",
      List(
        Vector(Cell.Utf8("")),
        Vector(Cell.Utf8("\tBANANA\t")),
        Vector(Cell.Utf8("  ")),
        Vector(Cell.Utf8("  APPLE  ")),
        Vector(Cell.Utf8("APPLE")),
        Vector(Cell.Utf8("APPLE")),
        Vector(Cell.Utf8("BANANA")),
        Vector(Cell.Utf8("CAFÉ")),
        Vector(Cell.Utf8("CAFÉ")),
        Vector(Cell.Null),
      ),
    )
  }

  "upper" should "key groups, keeping padded forms apart" in {
    agree(
      "select upper(s), count(*) from t group by upper(s) order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("\tBANANA\t"), Cell.Int64(1L)),
        Vector(Cell.Utf8("  "), Cell.Int64(1L)),
        Vector(Cell.Utf8("  APPLE  "), Cell.Int64(1L)),
        Vector(Cell.Utf8("APPLE"), Cell.Int64(2L)),
        Vector(Cell.Utf8("BANANA"), Cell.Int64(1L)),
        Vector(Cell.Utf8("CAFÉ"), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
    agree(
      "select lower(s), count(*) from t group by lower(s) order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("\tbanana\t"), Cell.Int64(1L)),
        Vector(Cell.Utf8("  "), Cell.Int64(1L)),
        Vector(Cell.Utf8("  apple  "), Cell.Int64(1L)),
        Vector(Cell.Utf8("apple"), Cell.Int64(2L)),
        Vector(Cell.Utf8("banana"), Cell.Int64(1L)),
        Vector(Cell.Utf8("café"), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }

  "ltrim" should "key groups" in {
    agree(
      "select ltrim(s), count(*) from t group by ltrim(s) order by 1",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(2L)),
        Vector(Cell.Utf8("\tBanana\t"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Apple  "), Cell.Int64(1L)),
        Vector(Cell.Utf8("BANANA"), Cell.Int64(1L)),
        Vector(Cell.Utf8("CAFÉ"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Café"), Cell.Int64(1L)),
        Vector(Cell.Utf8("apple"), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }

  "upper" should "feed count distinct and HAVING" in {
    agree(
      "select count(distinct upper(s)), count(*) from t",
      List(Vector(Cell.Int64(7L), Cell.Int64(10L))),
    )
    agree(
      "select upper(s), count(*) from t group by upper(s) having count(*) > 1 order by 1",
      List(
        Vector(Cell.Utf8("APPLE"), Cell.Int64(2L)),
        Vector(Cell.Utf8("CAFÉ"), Cell.Int64(2L)),
      ),
    )
  }

  "case and trim functions" should "publish nothing over an empty input" in {
    agree("select id, upper(s) from empty order by id", List.empty)
    agree("select id, trim(s) from empty order by id", List.empty)
  }

  "trim" should "refuse as a grouping key" in {
    // DuckDB returns 8 groups: (), (\tBanana\t, 1), (Apple, 1), (BANANA, 1),
    // (CAFÉ, 1), (Café, 1), (apple, 2), (NULL, 1).
    refused(
      "select trim(s), count(*) from t group by trim(s) order by 1",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "upper of trim" should "refuse as a grouping key" in {
    refused(
      "select upper(trim(s)), count(*) from t group by upper(trim(s)) order by 1",
      "a grouped select lists the keys",
      tables,
    )
  }

  "a case function" should "match DuckDB in a filter" in {
    agreePaths(
      "select id, s from t where upper(s) = 'APPLE' order by id",
      List(Vector(Cell.Int32(2), Cell.Utf8("apple")), Vector(Cell.Int32(9), Cell.Utf8("apple"))),
      tables,
    )
    agreePaths(
      "select id, s from t where trim(s) = 'Apple' order by id",
      List(Vector(Cell.Int32(1), Cell.Utf8("  Apple  "))),
      tables,
    )
    agreePaths(
      "select id, s from t where lower(s) = 'apple' order by id",
      List(Vector(Cell.Int32(2), Cell.Utf8("apple")), Vector(Cell.Int32(9), Cell.Utf8("apple"))),
      tables,
    )
    agreePaths(
      "select id from t where trim(s) like 'A%' order by id",
      List(Vector(Cell.Int32(1))),
      tables,
    )
  }

  "a case function" should "refuse as a join key" in {
    // DuckDB joins ids 2, 4, 9 on upper(s) = k, and ids 1, 2, 4, 9 on upper(trim(s)) = k.
    refused(
      "select t.id, t.s, keys.k from t join keys on upper(s) = keys.k order by t.id",
      "that SQL syntax is not supported",
      tables,
    )
    refused(
      "select t.id, keys.k from t join keys on upper(trim(s)) = keys.k order by t.id",
      "that SQL syntax is not supported",
      tables,
    )
    // DuckDB joins id 4 on s = k.
    refused(
      "select t.id, keys.k from t join keys on s = keys.k order by t.id",
      "a join key must be an int",
      tables,
    )
  }

  "upper" should "refuse in ORDER BY" in {
    refused("select id, s from t order by upper(s), id", "ORDER BY is not supported", tables)
  }
