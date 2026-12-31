package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1134: aggregates over grouped derived tables and CTEs — AVG of SUMs, MAX of COUNTs,
 * COUNT of groups, NULL groups, empty inputs, and joins of two grouped derived tables. CTE and
 * key-listing derived forms agree with DuckDB, as do grouped inners that omit the key and joins
 * on a grouped string key; key-only grouped inners and MAX over a Float64 average are refused.
 * DuckDB's expected rows are recorded in the assignment Results.
 */
final class TestAggregatesOverGroupedDerived1134 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableInts(
        "k",
        Array(1, 1, 2, 2, 3, 1, 0, 4),
        Array(true, true, true, true, true, true, false, true),
      ),
      WideInput.nullableStrings(
        "g",
        Array("x", "x", "y", "y", "z", "x", "", "w"),
        Array(true, true, true, true, true, true, false, true),
      ),
      WideInput.nullableInts(
        "v",
        Array(10, 20, 30, 0, 5, 7, 40, 0),
        Array(true, true, true, false, true, true, true, false),
      ),
    ),
    1,
  )

  private val te: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.nullableInts("k", Array.empty[Int], Array.empty[Boolean]),
      WideInput.nullableStrings("g", Array.empty[String], Array.empty[Boolean]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "te" -> te)

  /** An integer scalar aggregate over a derived table: Scarlet's `Value` against DuckDB's row. */
  private def scalar(sql: String, expected: Option[Long]): Unit =
    Sql.run(sql, input) match
      case QueryResult.Value(value, _) =>
        value shouldBe expected
        DuckConformance.query(sql, input) shouldBe List(
          Vector(expected.map(v => Cell.Int64(v)).getOrElse(Cell.Null)),
        )
      case QueryResult.Rows(_) => fail(s"$sql returned rows, expected a scalar")

  "aggregates over key-listing derived tables" should "agree with DuckDB" in {
    agreePaths(
      "select avg(s) from (select g, sum(v) as s from t group by g) d",
      List(Vector(Cell.Float64(28.0))),
      input,
    )
    agreePaths(
      "select avg(s) from (select g, sum(v) as s from t group by g having count(*) > 1) d",
      List(Vector(Cell.Float64(33.5))),
      input,
    )
    agreePaths(
      "select g, s from (select g, sum(v) as s from t group by g) d order by g",
      List(
        Vector(Cell.Utf8("w"), Cell.Null),
        Vector(Cell.Utf8("x"), Cell.Int64(37)),
        Vector(Cell.Utf8("y"), Cell.Int64(30)),
        Vector(Cell.Utf8("z"), Cell.Int64(5)),
        Vector(Cell.Null, Cell.Int64(40)),
      ),
      input,
    )
    scalar("select max(s) from (select g, sum(v) as s from t group by g) d", Some(40L))
    scalar("select count(*) from (select g, sum(v) as s from t group by g) d", Some(5L))
    scalar(
      "select count(*) from (select g, sum(v) as s from t group by g) d where s is null",
      Some(1L),
    )
    scalar(
      "select count(*) from (select g, sum(v) as s from t group by g) d where g is null",
      Some(1L),
    )
    scalar(
      "select sum(s) from (select g, sum(v) as s from t group by g) d where d.s > 10",
      Some(107L),
    )
  }

  it should "agree over CTEs, including a chained CTE and an empty input" in {
    agreePaths(
      "with per as (select g, sum(v) as s, count(*) as c from t group by g) select avg(s), max(c) from per",
      List(Vector(Cell.Float64(28.0), Cell.Int64(3))),
      input,
    )
    agreePaths(
      "with per as (select g, sum(v) as s, count(*) as c from t group by g) select g, s from per where s > 10 order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(37)),
        Vector(Cell.Utf8("y"), Cell.Int64(30)),
        Vector(Cell.Null, Cell.Int64(40)),
      ),
      input,
    )
    scalar(
      "with per as (select g, sum(v) as s from t group by g), top as (select * from per where s > 10) select count(*) from top",
      Some(3L),
    )
    agreePaths(
      "select avg(s) from (select g, sum(v) as s from te group by g) d",
      List(Vector(Cell.Null)),
      input,
    )
  }

  "joins of two grouped derived tables on an int key" should "agree with DuckDB" in {
    agreePaths(
      "select a.k, a.s, b.c from (select k, sum(v) as s from t group by k) a join (select k, count(*) as c from t group by k) b on a.k = b.k order by a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(37), Cell.Int64(3)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(5), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Null, Cell.Int64(1)),
      ),
      input,
    )
    agreePaths(
      "select a.k, a.s, b.c from (select k, sum(v) as s from t group by k) a left join (select k, count(*) as c from t group by k) b on a.k = b.k order by a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(37), Cell.Int64(3)),
        Vector(Cell.Int32(2), Cell.Int64(30), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(5), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(40), Cell.Null),
      ),
      input,
    )
    scalar(
      "select count(*) from (select k, sum(v) as s from t group by k) a join (select k, count(*) as c from t group by k) b on a.k = b.k",
      Some(4L),
    )
  }

  it should "accept grouped inners that omit or only list the key" in {
    agreePaths(
      "select avg(s) from (select sum(v) as s from t group by g) d",
      List(Vector(Cell.Float64(28.0))),
      input,
    )
  }

  it should "accept count-only grouped inners" in {
    agreePaths(
      "select max(c), min(c) from (select count(*) as c from t group by g) d",
      List(Vector(Cell.Int64(3), Cell.Int64(1))),
      input,
    )
  }

  it should "refuse key-only grouped inners" in {
    refused(
      "select count(*) from (select g from t group by g) d",
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
      input,
    )
    refused(
      "select count(*) from (select g from te group by g) d",
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
      input,
    )
  }

  it should "agree on a join on a grouped string key" in {
    val _ = duckPaths(
      "select a.g, a.s, b.c from (select g, sum(v) as s from t group by g) a join (select g, count(*) as c from t group by g) b on a.g = b.g order by a.g",
      input,
    )
  }
      "select a.g, a.s, b.c from (select g, sum(v) as s from t group by g) a join (select g, count(*) as c from t group by g) b on a.g = b.g order by a.g",
      input,
    )
  }

  it should "refuse MAX over a Float64 average" in {
    refused(
      "with per as (select g, avg(v) as a from t group by g) select max(a) from per",
      "max of Float64 is not supported",
      input,
    )
    refused(
      "select max(a) from (select g, avg(v) as a from t group by g) d",
      "max of Float64 is not supported",
      input,
    )
  }
