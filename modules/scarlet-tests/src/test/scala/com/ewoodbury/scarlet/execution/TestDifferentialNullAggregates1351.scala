package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1351: null-heavy aggregates against the DuckDB oracle through
 * [[SqlQueryCheck.duckPaths]] (optimize on and off, the row path, and DuckDB). Group 1 has every
 * value NULL, group 2 mixes values and NULLs, the NULL group key mixes both, and group 3 is fully
 * present. Any mismatch is recorded as `pending` with DuckDB's answer in a comment rather than
 * weakened; main code is untouched.
 */
final class TestDifferentialNullAggregates1351
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.nullableInts(
      "g",
      Array(1, 1, 2, 2, 2, 0, 0, 3),
      Array(true, true, true, true, true, false, false, true),
    ),
    WideInput.nullableInts(
      "i",
      Array(0, 0, 10, 0, 20, 5, 0, 7),
      Array(false, false, true, false, true, true, false, true),
    ),
    WideInput.nullableDoubles(
      "d",
      Array(0.0, 0.0, 1.5, 0.0, 2.5, 0.5, 0.0, 9.0),
      Array(false, false, true, false, true, true, false, true),
    ),
    WideInput.nullableDecimals(
      "dec",
      10,
      2,
      Array(0L, 0L, 100L, 0L, 200L, 50L, 0L, 700L),
      Array(false, false, true, false, true, true, false, true),
    ),
    WideInput.nullableStrings(
      "s",
      Array("", "", "a", "", "b", "z", "", "q"),
      Array(false, false, true, false, true, true, false, true),
    ),
  )

  private def agree(sql: String): Unit =
    val (rows, _) = duckPaths(sql, input)
    val _ = rows

  "all-null groups" should "agree on count, sum, avg, min and max over int" in {
    agree(
      "select g, count(*) as c, count(i) as ci, sum(i) as si, avg(i) as ai, " +
        "min(i) as mi, max(i) as xi from t group by g order by g",
    )
  }

  it should "agree on count, sum, avg, min and max over double" in {
    agree(
      "select g, count(d) as cd, sum(d) as sd, avg(d) as ad, min(d) as md, max(d) as xd " +
        "from t group by g order by g",
    )
  }

  it should "agree on sum, min and max over decimal" in {
    agree(
      "select g, sum(dec) as sdec, min(dec) as mdec, max(dec) as xdec from t group by g order by g",
    )
  }

  it should "agree on avg over decimal" in {
    agree("select g, avg(dec) as adec from t group by g order by g")
  }

  it should "agree on count, min and max over varchar" in {
    agree(
      "select g, count(s) as cs, min(s) as ms, max(s) as xs from t group by g order by g",
    )
  }

  it should "agree on count distinct over int, decimal and varchar" in {
    agree("select g, count(distinct i) as ci from t group by g order by g")
    agree("select g, count(distinct dec) as cdec from t group by g order by g")
    agree("select g, count(distinct s) as cs from t group by g order by g")
  }

  it should "agree on count distinct over double" in {
    // Finding (1351, same as 913): count(distinct) over Float64 is refused
    // ("distinct of Float64 is not supported"). DuckDB answers, ordered by g:
    // NULL -> 1, 1 -> 0, 2 -> 2, 3 -> 1.
    pending
    agree("select g, count(distinct d) as cd from t group by g order by g")
  }

  "null group keys" should "agree on count and sum over int" in {
    agree("select g, count(*) as c, count(i) as ci, sum(i) as si from t group by g order by g")
  }

  "where removes every row" should "agree grouped" in {
    agree(
      "select g, count(*) as c, count(i) as ci, sum(i) as si from t " +
        "where i > 999999 group by g order by g",
    )
  }

  it should "agree ungrouped, as a row set" in {
    agree(
      "select count(*) as c, count(i) as ci, sum(i) as si, avg(i) as ai, min(i) as mi " +
        "from t where i > 999999",
    )
  }

  "having" should "agree on count(col) = 0" in {
    agree(
      "select g, count(*) as c, count(i) as ci from t group by g having count(i) = 0 order by g",
    )
  }

  it should "agree on a null aggregate" in {
    agree(
      "select g, sum(i) as si, avg(i) as ai from t group by g having sum(i) is null order by g",
    )
  }

  "derived tables" should "agree on a grouped aggregate in a subquery" in {
    agree(
      "select g, c, ci, si from (select g, count(*) as c, count(i) as ci, sum(i) as si " +
        "from t group by g) as agg order by g",
    )
  }

  it should "agree joined back to its source" in {
    agree(
      "select t.g, agg.c, agg.ci, agg.si from t join " +
        "(select g, count(*) as c, count(i) as ci, sum(i) as si from t group by g) as agg " +
        "on agg.g = t.g order by t.g, agg.c",
    )
  }
