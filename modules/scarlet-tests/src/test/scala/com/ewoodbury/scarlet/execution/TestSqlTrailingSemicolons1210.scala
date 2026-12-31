package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1210: repeated trailing semicolons after one statement, as DuckDB accepts them.
 * `SqlParse.parse` now inspects the tokens the parser left unread and accepts only semicolons
 * (with whitespace between) before the end of input; a second statement or any other trailing text
 * keeps the `more than one statement is not supported` refusal. Semicolons inside string literals
 * and quoted identifiers are data and are untouched.
 */
final class TestSqlTrailingSemicolons1210 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.ints("v", Array(10, 20, 30, 40, 50, 60)),
        WideInput.strings("s", Array("a;;b", "plain", ";;", "tail;", "", "x")),
      ),
      1,
    ),
    "big" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(131073)(identity)),
        WideInput.ints("v", Array.tabulate(131073)(id => id % 100)),
      ),
      1,
    ),
  )

  private def ids(values: Int*): List[Vector[Cell]] =
    values.toList.map(id => Vector(Cell.Int32(id)))

  "a double semicolon" should "match DuckDB" in {
    agreePaths("select id from t;;", ids(1, 2, 3, 4, 5, 6), tables)
  }

  "semicolons with whitespace between them" should "match DuckDB" in {
    agreePaths("select id from t; ;", ids(1, 2, 3, 4, 5, 6), tables)
    agreePaths("select id from t ; ; ;", ids(1, 2, 3, 4, 5, 6), tables)
  }

  "three semicolons" should "match DuckDB" in {
    agreePaths("select id from t;;;", ids(1, 2, 3, 4, 5, 6), tables)
  }

  "a single trailing semicolon" should "still match DuckDB" in {
    agreePaths("select id from t;", ids(1, 2, 3, 4, 5, 6), tables)
  }

  "a trailing semicolon after a limit" should "match DuckDB" in {
    agreePaths("select id from t limit 2;;", ids(1, 2), tables)
  }

  "a trailing semicolon after an order by" should "match DuckDB" in {
    agreePaths("select id from t order by id desc limit 3;;", ids(6, 5, 4), tables)
  }

  "a semicolon inside a string literal" should "be data, not a terminator" in {
    agreePaths("select s from t where s = 'a;;b';;", List(Vector(Cell.Utf8("a;;b"))), tables)
    agreePaths("select s from t where s = ';;';;", List(Vector(Cell.Utf8(";;"))), tables)
    agreePaths(
      "select s from t order by id;;",
      List("a;;b", "plain", ";;", "tail;", "", "x").map(s => Vector(Cell.Utf8(s))),
      tables,
    )
  }

  "the last rows of a table with more than 131072 rows" should "match DuckDB" in {
    agreePaths(
      "select id from big where id > 131070;;",
      ids(131071, 131072),
      tables,
    )
  }

  "a limited scan of a table with more than 131072 rows" should "match DuckDB" in {
    agreePaths("select id from big limit 2;;", ids(0, 1), tables)
  }

  "a second statement" should "be refused by name" in {
    refused("select id from t;; select id from t", "more than one statement", tables)
    refused("select id from t; select id from t", "more than one statement", tables)
  }

  "a second statement after repeated semicolons" should "be refused by name" in {
    refused("select id from t;;; drop table t", "more than one statement", tables)
    refused("select id from t; drop table t", "more than one statement", tables)
  }

  "trailing text after semicolons" should "be refused by name" in {
    refused("select id from t;; junk", "more than one statement", tables)
  }
