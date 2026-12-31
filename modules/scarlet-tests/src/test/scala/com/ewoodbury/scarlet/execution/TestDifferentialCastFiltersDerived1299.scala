package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1299: casts inside derived-table filters and outer aggregation. Every query is
 * checked on all paths and against the DuckDB oracle with [[SqlQueryCheck.duckPaths]], except
 * ungrouped single aggregates, which answer as scalar `Long`s and use [[scalarDuck]]. Shapes that
 * Scarlet cannot answer are pinned as pending with DuckDB's expected result noted in the Results
 * on the assignment.
 */
final class TestDifferentialCastFiltersDerived1299 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableStrings(
        "s",
        Array("42", "7", "bad", "x", "-3", "100", "x9", "15"),
        Array(true, true, true, false, true, true, true, true),
      ),
      WideInput.nullableInts(
        "i",
        Array(42, 7, 0, 100, -3, 15, 42, 1),
        Array(true, true, false, true, true, true, true, true),
      ),
      WideInput.decimals("d", 6, 2, Array(7050L, 2000L, 6000L, 0L, -350L, 1525L, 7050L, 100L)),
      WideInput.dates("dt", Array(19737, 19738, -1, 0, 20000, 19737, 19738, 0)),
      WideInput.timestamps(
        "ts",
        Array(
          1743316800000000L, 1743316800000000L, -3600000000L, 0L, 1743316800000000L,
          1743316800000000L, 1743316800000000L, 0L,
        ),
      ),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.nullableStrings("s", Array.empty[String], Array.empty[Boolean]),
      WideInput.nullableInts("i", Array.empty[Int], Array.empty[Boolean]),
      WideInput.decimals("d", 6, 2, Array.empty[Long]),
      WideInput.dates("dt", Array.empty[Int]),
      WideInput.timestamps("ts", Array.empty[Long]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "te" -> empty)

  /**
   * An ungrouped single aggregate answers as a scalar `Long`, not rows; compare it with DuckDB.
   */
  private def scalarDuck(sql: String): Unit =
    val actual = Sql.run(sql, input) match
      case QueryResult.Value(Some(value), _) => Cell.Int64(value)
      case other => fail(s"expected a scalar value for $sql, got $other")
    DuckConformance.query(sql, input) shouldBe List(Vector(actual))

  "an outer sum over a derived table filtered by try_cast" should "match DuckDB" in {
    scalarDuck(
      "select sum(v) from (select try_cast(s as int) as v from t where try_cast(s as int) is not null) x",
    )
  }

  "a derived try_cast filtered on the outside" should "match DuckDB" in {
    duckPaths(
      "select id from (select id, cast(s as int) as v from t where s in ('42', '7', '-3')) x where v > 0 order by id",
      input,
    )
  }

  "group by a cast integer in a derived table" should "match DuckDB" in {
    duckPaths(
      "select v, count(*) from (select cast(i as bigint) as v from t where i is not null) x group by v order by v",
      input,
    )
  }

  "group by cast(ts as date) across 1970" should "match DuckDB" in {
    // The DuckDB oracle reads DATE back as an Int32 day count, so pin Scarlet's Cell.Date
    // rows with samePaths (values verified identical to DuckDB by probe).
    val (columnar, _) = samePaths(
      "select dd, count(*) from (select cast(ts as date) as dd from t) x group by dd order by dd",
      input,
    )
    columnar shouldBe List(
      Vector(Cell.Date(-1), Cell.Int64(1L)),
      Vector(Cell.Date(0), Cell.Int64(2L)),
      Vector(Cell.Date(20177), Cell.Int64(5L)),
    )
  }

  "group by cast(dt as timestamp)" should "match DuckDB" in {
    duckPaths(
      "select tt, count(*) from (select cast(dt as timestamp) as tt from t) x group by tt order by tt",
      input,
    )
  }

  "distinct over cast(i as varchar)" should "match DuckDB" in {
    duckPaths("select distinct cast(i as varchar) from t order by 1", input)
  }

  "try_cast of invalid text grouped with count" should "match DuckDB" in {
    duckPaths(
      "select v, count(*) from (select try_cast(s as int) as v from t) x group by v order by v",
      input,
    )
  }

  "a decimal column cast to bigint grouped" should "match DuckDB" in {
    // Pending: cast(d as bigint) is refused by name in SqlCast ("CAST is not supported").
    // DuckDB truncates each decimal to a bigint (70, 20, 60, 0, -3, 15, 70, 1).
    pending
  }

  "a count over a derived try_cast table" should "match DuckDB" in {
    scalarDuck("select count(*) from (select try_cast(s as int) as v from t) x")
  }

  "casts over an empty derived table" should "match DuckDB" in {
    duckPaths(
      "select v, count(*) from (select try_cast(s as int) as v from te) x group by v order by v",
      input,
    )
  }
