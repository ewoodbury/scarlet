package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1068: `LIKE`, `NOT LIKE` and `ILIKE` with `%` and `_` at the start, end and middle,
 * patterns matching the empty string, NULL values and patterns, an empty input, and non-ASCII
 * text. Every agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the
 * row path, and the DuckDB oracle.
 *
 * Eight `ESCAPE` shapes are pinned as named refusals (`LIKE is not supported`, raised by
 * `SqlPred.refuseLike`): the escape character is not yet threaded through the core `LikeMatch`
 * matcher. Their DuckDB answers are recorded in the assignment's `## Results`.
 */
final class TestLikePatterns1068 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "words" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12).map(Cell.Int32.apply),
        ),
        input(
          "w",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("Apple"),
            Cell.Utf8("apple"),
            Cell.Utf8("banana"),
            Cell.Utf8("Éclair"),
            Cell.Utf8("éclair"),
            Cell.Utf8(""),
            Cell.Null,
            Cell.Utf8("100%"),
            Cell.Utf8("100x"),
            Cell.Utf8("a_b"),
            Cell.Utf8("aab"),
            Cell.Utf8("back\\slash"),
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("w", ColumnKind.Utf8, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  private def refused(sql: String): Unit =
    refused(sql, "LIKE is not supported", tables)

  "LIKE with a leading wildcard" should "match the middle of a word" in {
    agree("select k from words where w like '%a%' order by k")
    agree("select k from words where w like '%\\%%' order by k")
  }

  "LIKE with a trailing wildcard" should "match the prefix" in {
    agree("select k from words where w like 'A%' order by k")
    agree("select k from words where w like 'é%' order by k")
  }

  "LIKE with a trailing literal" should "match the suffix" in {
    agree("select k from words where w like '%le' order by k")
    agree("select k from words where w like '%slash' order by k")
  }

  "LIKE with an underscore" should "match exactly one character" in {
    agree("select k from words where w like '_pple' order by k")
    agree("select k from words where w like '_____ ' order by k")
    agree("select k from words where w like 'a_b' order by k")
    agree("select k from words where w like 'a_b' and w <> 'aab' order by k")
  }

  "LIKE with only wildcards" should "match every non-null value, including the empty string" in {
    agree("select k from words where w like '%' order by k")
    agree("select k from words where w like '%%' order by k")
  }

  "LIKE with an empty pattern" should "match only the empty string" in {
    agree("select k from words where w like '' order by k")
  }

  "NOT LIKE" should "keep the non-matching non-null rows" in {
    agree("select k from words where w not like 'A%' order by k")
    agree("select k from words where w not like '%' order by k")
  }

  "LIKE as a boolean column" should "keep NULLs unknown" in {
    agree("select k, w like 'A%' as ok from words order by k")
    agree("select k, w not like 'A%' as ok from words order by k")
  }

  "ILIKE" should "fold case, including non-ASCII letters" in {
    agree("select k from words where w ilike 'a%' order by k")
    agree("select k from words where w ilike 'é%' order by k")
    agree("select k from words where w ilike 'BANANA' order by k")
    agree("select k from words where w ilike 'éclair' order by k")
    agree("select k from words where w ilike '_____ ' order by k")
  }

  "NOT ILIKE" should "keep the non-matching non-null rows" in {
    agree("select k from words where w not ilike 'a%' order by k")
    agree("select k, w not ilike 'A%' as ok from words order by k")
  }

  "a NULL pattern" should "keep no rows" in {
    agree("select k from words where w like null order by k")
    agree("select k from words where null like 'A%' order by k")
    agree("select k, w like null as ok from words order by k")
  }

  "LIKE over an empty input" should "return no rows" in {
    agree("select k from empty where w like 'A%' order by k")
    agree("select k from empty where w ilike '%' order by k")
  }

  "an escaped percent" should "be refused by name" in {
    // DuckDB returns (8): the literal "100%".
    refused("select k from words where w like '100!%' escape '!' order by k")
  }

  "an escaped underscore" should "be refused by name" in {
    // DuckDB returns (10): the literal "a_b".
    refused("select k from words where w like 'a!_b' escape '!' order by k")
  }

  "an escaped escape character" should "be refused by name" in {
    // DuckDB returns (12): the literal "back\slash".
    refused("select k from words where w like 'back!\\slash' escape '!' order by k")
  }

  "a wildcard pattern with an escape" should "be refused by name" in {
    // DuckDB returns every non-null row (1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12).
    refused("select k from words where w like '%' escape '!' order by k")
  }

  "a backslash escape" should "be refused by name" in {
    // DuckDB returns (8): the literal "100%".
    refused("select k from words where w like '%\\%%' escape '\\' order by k")
  }

  "an escaped LIKE as a boolean column" should "be refused by name" in {
    /* DuckDB returns (false, false, false, false, false, false, null, true, false, false, false,
     * false). */
    refused("select k, w like '100!%' escape '!' as ok from words order by k")
  }

  "an escaped ILIKE" should "be refused by name" in {
    // DuckDB returns no rows: "A!_pple" with '!' escaping '_' matches no word.
    refused("select k from words where w ilike 'A!_pple' escape '!' order by k")
  }

  "an empty escape" should "be refused by name" in {
    // DuckDB returns (1): the empty escape disables escaping, so 'A%' is an ordinary pattern.
    refused("select k from words where w like 'A%' escape '' order by k")
  }
