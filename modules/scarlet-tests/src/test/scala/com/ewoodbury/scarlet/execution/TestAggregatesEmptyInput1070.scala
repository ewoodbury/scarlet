package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1070: aggregates over empty inputs, global and grouped. Every query agrees with
 * DuckDB: counts over an empty input are 0, sum/min/max are NULL, and grouped aggregates produce
 * no rows. Global single aggregates return `QueryResult.Value`, so those go through [[scalar]]
 * instead of `agreePaths`.
 */
final class TestAggregatesEmptyInput1070 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings("g", Array("x", "x", "y"), Array(true, true, true)),
      WideInput.nullableInts("v", Array(10, 20, 30), Array(true, true, false)),
      WideInput.ints("w", Array(1, 2, 3)),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings("g", Array.empty[String], Array.empty[Boolean]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("w", Array.empty[Int]),
    ),
    1,
  )

  private val other: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("w", Array(10, 20)),
      WideInput.ints("z", Array(100, 200)),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "empty" -> empty, "other" -> other)

  /** A global single aggregate: Scarlet's `Value` against DuckDB's one row. */
  private def scalar(sql: String, expected: Option[Long]): Unit =
    Sql.run(sql, input) match
      case QueryResult.Value(value, _) =>
        value shouldBe expected
        DuckConformance.query(sql, input) shouldBe List(
          Vector(expected.map(v => Cell.Int64(v)).getOrElse(Cell.Null)),
        )
      case QueryResult.Rows(_) => fail(s"$sql returned rows, expected a scalar")

  "global aggregates" should "agree with DuckDB on an empty table" in {
    scalar("select count(*) from empty", Some(0L))
    scalar("select count(v) from empty", Some(0L))
    scalar("select sum(v) from empty", None)
    scalar("select min(v) from empty", None)
    scalar("select max(v) from empty", None)
    scalar("select count(*) from empty where w > 1", Some(0L))
    agreePaths("select avg(v) from empty", List(Vector(Cell.Null)), input)
    agreePaths("select sum(v), count(*) from empty", List(Vector(Cell.Null, Cell.Int64(0))), input)
  }

  it should "agree with DuckDB on a filter that removes every row" in {
    scalar("select count(*) from t where w > 100", Some(0L))
    scalar("select count(v) from t where w > 100", Some(0L))
    scalar("select sum(v) from t where w > 100", None)
    scalar("select min(v) from t where w > 100", None)
    scalar("select max(v) from t where w > 100", None)
    scalar("select count(*) from t where w > 100 and w < 0", Some(0L))
    agreePaths("select avg(v) from t where w > 100", List(Vector(Cell.Null)), input)
  }

  it should "agree with DuckDB on an empty join result" in {
    scalar("select count(*) from t join other on t.w = other.w", Some(0L))
    agreePaths(
      "select t.g, count(*) from t join other on t.w = other.w group by t.g",
      List.empty,
      input,
    )
  }

  "grouped aggregates" should "produce no rows over an empty input" in {
    agreePaths("select g, count(*) from empty group by g", List.empty, input)
    agreePaths("select g, count(*) from t where w > 100 group by g", List.empty, input)
    agreePaths("select g, count(v) from t where w > 100 group by g", List.empty, input)
    agreePaths("select g, sum(v) from t where w > 100 group by g", List.empty, input)
    agreePaths("select g, min(v) from t where w > 100 group by g", List.empty, input)
    agreePaths("select g, count(*) from t group by g having count(*) > 10", List.empty, input)
    agreePaths(
      "select g, count(*) from t group by g having count(*) > 0",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2)),
        Vector(Cell.Utf8("y"), Cell.Int64(1)),
      ),
      input,
    )
  }
