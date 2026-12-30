package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1176: conditional aggregates — `SUM`/`COUNT`/`AVG`/`MAX` over `CASE`, grouped by one
 * and several keys, over joins, with NULL branches and empty inputs. All agree with DuckDB.
 * `FILTER (WHERE ...)` is refused by lead-owned `SqlGroup` (`a grouped select lists the keys, then
 * count, sum, min, max, and count(distinct)`); DuckDB's expected rows are recorded in the
 * assignment's Results.
 */
final class TestConditionalAggregates1176 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput
        .nullableStrings("g", Array("x", "x", "y", "y", ""), Array(true, true, true, true, false)),
      WideInput.nullableInts("v", Array(10, 20, 30, 0, 7), Array(true, true, true, false, true)),
      WideInput.ints("h", Array(1, 2, 1, 2, 1)),
    ),
    1,
  )
  private val te: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings("g", Array.empty[String], Array.empty[Boolean]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("h", Array.empty[Int]),
    ),
    1,
  )
  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("h", Array(1, 2)),
      WideInput.nullableStrings("label", Array("one", "two"), Array(true, true)),
    ),
    1,
  )
  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "te" -> te, "r" -> r)

  "sum, count, avg, and max over CASE" should "agree with DuckDB, grouped by one key" in {
    agreePaths(
      "select g, sum(case when v > 15 then v else 0 end) as s from t group by g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(20L)),
        Vector(Cell.Utf8("y"), Cell.Int64(30L)),
        Vector(Cell.Null, Cell.Int64(0L)),
      ),
      input,
    )
    agreePaths(
      "select g, count(case when v > 15 then 1 end) as n from t group by g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(1L)),
        Vector(Cell.Utf8("y"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(0L)),
      ),
      input,
    )
    agreePaths(
      "select g, avg(case when v > 15 then v end) as a from t group by g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Float64(20.0)),
        Vector(Cell.Utf8("y"), Cell.Float64(30.0)),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select g, max(case when v > 15 then v else null end) as m from t group by g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int32(20)),
        Vector(Cell.Utf8("y"), Cell.Int32(30)),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select g, sum(case when v > 15 then v else null end) as s from t group by g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(20L)),
        Vector(Cell.Utf8("y"), Cell.Int64(30L)),
        Vector(Cell.Null, Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select g, avg(case when h = 1 then v end) as a from t group by g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Float64(10.0)),
        Vector(Cell.Utf8("y"), Cell.Float64(30.0)),
        Vector(Cell.Null, Cell.Float64(7.0)),
      ),
      input,
    )
  }

  it should "agree with several keys, in a join, and in HAVING" in {
    agreePaths(
      "select g, h, sum(case when v > 15 then v else 0 end) as s from t group by g, h order by 1, 2",
      List(
        Vector(Cell.Utf8("x"), Cell.Int32(1), Cell.Int64(0L)),
        Vector(Cell.Utf8("x"), Cell.Int32(2), Cell.Int64(20L)),
        Vector(Cell.Utf8("y"), Cell.Int32(1), Cell.Int64(30L)),
        Vector(Cell.Utf8("y"), Cell.Int32(2), Cell.Int64(0L)),
        Vector(Cell.Null, Cell.Int32(1), Cell.Int64(0L)),
      ),
      input,
    )
    agreePaths(
      "select g, sum(case when v > 15 then v else 0 end) as s from t join r on t.h = r.h group by g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(20L)),
        Vector(Cell.Utf8("y"), Cell.Int64(30L)),
        Vector(Cell.Null, Cell.Int64(0L)),
      ),
      input,
    )
    agreePaths(
      "select g, count(case when v > 15 then 1 end) as n from t group by g having count(*) > 1 order by 1",
      List(Vector(Cell.Utf8("x"), Cell.Int64(1L)), Vector(Cell.Utf8("y"), Cell.Int64(1L))),
      input,
    )
    agreePaths(
      "select g, sum(case v when 10 then 1 when 20 then 2 else 3 end) as s from t group by g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(3L)),
        Vector(Cell.Utf8("y"), Cell.Int64(6L)),
        Vector(Cell.Null, Cell.Int64(3L)),
      ),
      input,
    )
  }

  it should "agree on empty input and on global aggregates" in {
    agreePaths(
      "select g, sum(case when v > 15 then v else 0 end) as s from te group by g order by 1",
      List.empty,
      input,
    )
    Sql.run("select sum(case when v > 15 then v else 0 end) as s from te", input) match
      case QueryResult.Value(None, _) => ()
      case other => fail(s"expected NULL, got $other")
    Sql.run("select sum(case when v is null then 99 else v end) as s from t", input) match
      case QueryResult.Value(Some(166L), _) => ()
      case other => fail(s"expected 166, got $other")
  }

  "FILTER (WHERE ...)" should "be refused by name" in {
    refused(
      "select g, sum(v) filter (where v > 15) as s from t group by g order by 1",
      "a grouped select lists the keys",
      input,
    )
    refused(
      "select g, count(*) filter (where v > 15) as n from t group by g order by 1",
      "a grouped select lists the keys",
      input,
    )
  }
