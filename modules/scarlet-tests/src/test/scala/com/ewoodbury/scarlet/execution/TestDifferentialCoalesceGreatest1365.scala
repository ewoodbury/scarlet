package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

/**
 * DuckDB differential for `COALESCE`, `NULLIF`, `IFNULL`, `GREATEST` and `LEAST` with mixed INT,
 * BIGINT, DOUBLE, DECIMAL(10,2), VARCHAR and DATE columns and literals, including all-NULL rows
 * and 3+ arguments (assignment 1365). Functions are checked as projections, in `WHERE`, as
 * `GROUP BY` keys, and inside `SUM`/`AVG`/`MIN`/`MAX` through [[SqlQueryCheck.duckPaths]]
 * (optimize on/off and the row path). Arity refusals are pinned.
 */
final class TestDifferentialCoalesceGreatest1365
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  "coalesce of int, long and double columns" should "match DuckDB and widen" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(3L)),
      Vector(Cell.Int32(2), Cell.Int64(20L)),
      Vector(Cell.Int32(3), Cell.Int64(7L)),
      Vector(Cell.Int32(4), Cell.Int64(40L)),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Int64(1L)),
    )
    val _ = agreePaths("select k, coalesce(i, j) from t order by k", expected, tables)
    val byDouble = List(
      Vector(Cell.Int32(1), Cell.Float64(3.0)),
      Vector(Cell.Int32(2), Cell.Float64(20.0)),
      Vector(Cell.Int32(3), Cell.Float64(7.0)),
      Vector(Cell.Int32(4), Cell.Float64(40.0)),
      Vector(Cell.Int32(5), Cell.Null),
      Vector(Cell.Int32(6), Cell.Float64(1.0)),
    )
    val _ = agreePaths("select k, coalesce(i, j, x) from t order by k", byDouble, tables)
  }

  "coalesce with literal fallbacks" should "match DuckDB" in {
    val (intFallback, _) = duckPaths("select k, coalesce(i, 7) from t order by k", tables)
    val _ = intFallback
    val (doubleFallback, _) = duckPaths("select k, coalesce(x, 2.5) from t order by k", tables)
    val _ = doubleFallback
    val (textFallback, _) =
      duckPaths("select k, coalesce(s, 'fallback') from t order by k", tables)
    val _ = textFallback
  }

  "coalesce of a decimal with a fractional literal and of a date with a date literal" should "be refused" in {
    refused("select k, coalesce(dec, 1.25) from t order by k", "not supported", tables)
    refused("select k, coalesce(d, date '2020-01-01') from t order by k", "not supported", tables)
  }

  "coalesce with a NULL literal argument" should "skip it" in {
    val (columnar, _) = duckPaths("select k, coalesce(i, null, j) from t order by k", tables)
    val _ = columnar
  }

  "ifnull" should "match DuckDB for numeric and text pairs" in {
    val (numeric, _) = duckPaths("select k, ifnull(j, x) from t order by k", tables)
    val _ = numeric
    val (text, _) = duckPaths("select k, ifnull(s, 'none') from t order by k", tables)
    val _ = text
  }

  "nullif" should "match DuckDB for int, double and decimal pairs" in {
    val (int, _) = duckPaths("select k, nullif(i, 3) from t order by k", tables)
    val _ = int
    val (double, _) = duckPaths("select k, nullif(x, 2.5) from t order by k", tables)
    val _ = double
    val (decimal, _) = duckPaths("select k, nullif(dec, 1.50) from t order by k", tables)
    val _ = decimal
  }

  "greatest and least" should "match DuckDB across kinds" in {
    val (intLong, _) = duckPaths("select k, greatest(i, j), least(i, j) from t order by k", tables)
    val _ = intLong
    val (doubleDecimal, _) = duckPaths(
      "select k, greatest(x, dec), least(x, dec) from t order by k",
      tables,
    )
    val _ = doubleDecimal
    val (text, _) = duckPaths(
      "select k, greatest(s, 'cherry'), least(s, 'cherry') from t order by k",
      tables,
    )
    val _ = text
    val (threeArgs, _) = duckPaths(
      "select k, greatest(i, j, x), least(i, j, x) from t order by k",
      tables,
    )
    val _ = threeArgs
  }

  "greatest and least of dates" should "agree on every path" in {
    // DuckDB returns the same epoch days (verified against DuckConformance.query), but its
    // DATE results read back as Int32, so this uses samePaths with pinned Cell.Date values.
    val expected = List(
      Vector(Cell.Int32(1), Cell.Date(day("2020-01-15")), Cell.Date(day("2020-01-15"))),
      Vector(Cell.Int32(2), Cell.Null, Cell.Null),
      Vector(Cell.Int32(3), Cell.Date(day("2024-06-01")), Cell.Date(day("2024-06-01"))),
      Vector(Cell.Int32(4), Cell.Date(day("2019-12-31")), Cell.Date(day("2019-12-31"))),
      Vector(Cell.Int32(5), Cell.Null, Cell.Null),
      Vector(Cell.Int32(6), Cell.Date(day("2021-03-05")), Cell.Date(day("2021-03-05"))),
    )
    val (columnar, _) =
      samePaths("select k, greatest(d, d), least(d, d) from t order by k", tables)
    columnar shouldBe expected
    refused(
      "select k, greatest(d, date '2020-06-01') from t order by k",
      "not supported",
      tables,
    )
  }

  "these functions in a WHERE filter" should "match DuckDB" in {
    val (coalesce, _) = duckPaths("select k from t where coalesce(i, 0) > 2 order by k", tables)
    val _ = coalesce
    val (greatest, _) =
      duckPaths("select k from t where greatest(x, 2.0) > 2.5 order by k", tables)
    val _ = greatest
    val (nullif, _) =
      duckPaths("select k from t where nullif(i, 3) is not null order by k", tables)
    val _ = nullif
  }

  "these functions as GROUP BY keys" should "match DuckDB" in {
    val (coalesce, _) = duckPaths(
      "select coalesce(i, -1) as key, count(*) from t group by key order by key",
      tables,
    )
    val _ = coalesce
    val (greatest, _) = duckPaths(
      "select greatest(i, j) as key, count(*) from t group by key order by key nulls last",
      tables,
    )
    val _ = greatest
  }

  "these functions inside aggregates" should "match DuckDB" in {
    val (sum, _) = duckPaths("select sum(coalesce(i, 0)), sum(coalesce(dec, 0)) from t", tables)
    val _ = sum
    refused("select sum(coalesce(dec, 0.0)) from t", "not supported", tables)
    val (avg, _) = duckPaths("select avg(coalesce(x, 0.0)) from t", tables)
    val _ = avg
    val (minMax, _) = duckPaths(
      "select min(greatest(i, j)), max(coalesce(j, 0)) from t",
      tables,
    )
    val _ = minMax
  }

  "single-argument forms" should "be refused" in {
    refused("select coalesce(i) from t", "not supported", tables)
    refused("select ifnull(i) from t", "not supported", tables)
    refused("select nullif(i) from t", "not supported", tables)
    refused("select greatest(i) from t", "not supported", tables)
    refused("select least(i) from t", "not supported", tables)
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5, 6)),
          WideInput.nullableInts(
            "i",
            Array(3, 0, 7, 0, 0, 1),
            Array(true, false, true, false, false, true),
          ),
          WideInput.nullableLongs(
            "j",
            Array(10L, 20L, 0L, 40L, 0L, 0L),
            Array(true, true, false, true, false, false),
          ),
          WideInput.nullableDoubles(
            "x",
            Array(2.5, 0.0, 7.5, 1.5, 0.0, 9.0),
            Array(true, false, true, true, false, true),
          ),
          WideInput.nullableDecimals(
            "dec",
            10,
            2,
            Array(150L, 0L, 250L, 100L, 0L, 50L),
            Array(true, false, true, true, false, true),
          ),
          WideInput.nullableStrings(
            "s",
            Array("apple", "x", "cherry", "banana", "x", "date"),
            Array(true, false, true, true, false, true),
          ),
          WideInput.nullableDates(
            "d",
            Array(
              day("2020-01-15"),
              0,
              day("2024-06-01"),
              day("2019-12-31"),
              0,
              day("2021-03-05"),
            ),
            Array(true, false, true, true, false, true),
          ),
        ),
        1,
      ),
    )

  private def day(text: String): Int =
    DateRule.parseDay(text).getOrElse(sys.error(text))
