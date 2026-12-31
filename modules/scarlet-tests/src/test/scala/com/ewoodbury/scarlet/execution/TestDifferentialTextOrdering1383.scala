package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*

import DifferentialFixtures.input

/**
  * Assignment 1383: text ordering against the DuckDB oracle through [[SqlQueryCheck.duckPaths]]
  * (optimize on and off, the row path, and DuckDB). VARCHAR values with mixed case, leading and
  * trailing spaces, the empty string, NULL, accented letters, CJK, an emoji (a supplementary
  * character, where UTF-16 and UTF-8 order differ), and common prefixes. ORDER BY ASC/DESC with
  * a unique tiebreaker, MIN/MAX grouped and ungrouped, `<`, `>=`, `BETWEEN` on text literals,
  * and text keys of DISTINCT. Mismatches are recorded as `pending` with DuckDB's answer in a
  * comment; main code is untouched.
  */
final class TestDifferentialTextOrdering1383 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val values: Vector[Cell] = Vector(
    Cell.Utf8("apple"),
    Cell.Utf8("Apple"),
    Cell.Utf8("APPLE"),
    Cell.Utf8("apple "),
    Cell.Utf8(" apple"),
    Cell.Utf8(""),
    Cell.Null,
    Cell.Utf8("banana"),
    Cell.Utf8("éclair"),
    Cell.Utf8("zebra"),
    Cell.Utf8("中"),
    Cell.Utf8("😀"),
    Cell.Utf8("apple"),
    Cell.Utf8("app"),
    Cell.Utf8("apple2"),
  )

  private val tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          input("rn", ColumnKind.Int32, Vector((0 until values.size).map(i => Cell.Int32(i))*)),
          input("s", ColumnKind.Utf8, values),
          input("g", ColumnKind.Int32, Vector.fill(values.size)(1).map(Cell.Int32(_))),
        ),
        1,
      ),
    )

  private def agree(sql: String): Unit =
    val (rows, _) = duckPaths(sql, tables)
    val _ = rows

  "order by" should "agree ascending and descending with a tiebreaker" in {
    agree("select rn, s from t order by s, rn")
    agree("select rn, s from t order by s desc, rn")
  }

  it should "agree with nulls last" in {
    agree("select rn, s from t order by s asc nulls last, rn")
  }

  "min and max" should "agree ungrouped" in {
    agree("select min(s), max(s), count(*) from t")
  }

  it should "agree grouped" in {
    agree("select g, min(s) as lo, max(s) as hi, count(*) as n from t group by g order by g")
  }

  "comparisons" should "agree below and above a literal" in {
    agree("select rn, s from t where s < 'b' order by rn")
    agree("select rn, s from t where s < 'Apple' order by rn")
    agree("select rn, s from t where s > 'apple' order by rn")
    agree("select rn, s from t where s > 'z' order by rn")
    agree("select rn, s from t where s >= '😀' order by rn")
  }

  it should "agree at and above a literal" in {
    agree("select rn, s from t where s >= 'apple' order by rn")
  }

  it should "agree on equality" in {
    agree("select s from t where s = 'apple' order by rn")
  }

  "between" should "agree on text literals" in {
    agree("select rn, s from t where s between 'apple' and 'banana' order by rn")
  }

  "distinct" should "agree on text keys" in {
    agree("select distinct s from t order by s")
  }
