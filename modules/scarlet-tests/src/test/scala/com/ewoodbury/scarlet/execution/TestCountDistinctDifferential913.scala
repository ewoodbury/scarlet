package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 913: COUNT(DISTINCT) against the DuckDB oracle. Nulls are ignored. Grouped and
 * ungrouped cases cover int, bigint, decimal, text, and date columns, and empty input. Every query
 * runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB
 * oracle). Two DuckDB-supported shapes are not covered, and are recorded in the assignment Results
 * instead: COUNT(DISTINCT) on a float column, and several distinct counts in one grouped select.
 * Both need columnar changes.
 */
final class TestCountDistinctDifferential913 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  // 2026-01-01 is epoch day 20454.
  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.nullableInts(
      "i",
      Array(1, 1, 2, 0, 1, 3, 0),
      Array(true, true, true, false, true, true, false),
    ),
    WideInput.nullableLongs(
      "l",
      Array(1L, 1L, 2L, 0L, 2L, 0L, 0L),
      Array(true, true, true, false, true, false, false),
    ),
    WideInput.nullableDecimals(
      "d",
      10,
      2,
      Array(100L, 100L, 250L, 0L, 150L, 300L, 0L),
      Array(true, true, true, false, true, true, false),
    ),
    WideInput.nullableDoubles(
      "f",
      Array(1.0, 1.0, 2.5, 0.0, -0.0, 0.0, 0.0),
      Array(true, true, true, false, true, true, false),
    ),
    WideInput.nullableStrings(
      "s",
      Array("a", "a", "b", "x", "c", "d", "x"),
      Array(true, true, true, false, true, true, false),
    ),
    WideInput.nullableDates(
      "dt",
      Array(20454, 20454, 20455, 0, 20454, 0, 0),
      Array(true, true, true, false, true, false, false),
    ),
    WideInput.strings("g", Array("x", "x", "x", "x", "y", "y", "y")),
  )

  "count(distinct)" should "ignore nulls over int, bigint, decimal, text, and date" in {
    val _ = agreePaths(
      "select count(distinct i), count(distinct l), count(distinct d), " +
        "count(distinct s), count(distinct dt) from t",
      List(Vector(Cell.Int64(3L), Cell.Int64(2L), Cell.Int64(4L), Cell.Int64(4L), Cell.Int64(2L))),
      input,
    )
  }

  "count(distinct)" should "count per group, ignoring nulls" in {
    val _ = agreePaths(
      "select g, count(distinct i) from t group by g order by g",
      List(Vector(Cell.Utf8("x"), Cell.Int64(2L)), Vector(Cell.Utf8("y"), Cell.Int64(2L))),
      input,
    )
    val _ = agreePaths(
      "select g, count(distinct s) from t group by g order by g",
      List(Vector(Cell.Utf8("x"), Cell.Int64(2L)), Vector(Cell.Utf8("y"), Cell.Int64(2L))),
      input,
    )
    val _ = agreePaths(
      "select g, count(distinct dt) from t group by g order by g",
      List(Vector(Cell.Utf8("x"), Cell.Int64(2L)), Vector(Cell.Utf8("y"), Cell.Int64(1L))),
      input,
    )
  }

  "count(distinct)" should "be zero on empty input" in {
    // A lone aggregate is a scalar, not a row set, so check the three paths directly.
    val values = Vector((true, true), (false, true), (true, false)).map {
      case (optimize, columnar) =>
        EngineConfig.set(base.copy(optimize = optimize, columnarExecution = columnar))
        Sql.run("select count(distinct i) from t where i > 999999", input) match
          case QueryResult.Value(Some(value), _) => value
          case other => fail(s"expected a scalar: $other")
    }
    values.distinct shouldBe Vector(0L)
  }

  "count(distinct)" should "refuse several arguments, as DuckDB does" in {
    refused("select count(distinct i, l) from t", "that function", input)
    refused("select count(distinct i, s) from t", "that function", input)
  }
