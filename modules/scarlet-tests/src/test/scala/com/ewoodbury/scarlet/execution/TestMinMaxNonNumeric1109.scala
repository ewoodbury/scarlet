package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1109: MIN and MAX over strings, dates and timestamps. Global and grouped min/max
 * agree with DuckDB (empty strings sort first, non-ASCII last, nulls ignored, all-null groups
 * collapse to the present value). Filtered min/max and min/max inside a scalar subquery are
 * refused; DuckDB's expected rows are recorded in the assignment Results.
 */
final class TestMinMaxNonNumeric1109 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.ints("g", Array(1, 1, 2, 2, 3, 3)),
      WideInput.nullableStrings(
        "s",
        Array("b", "a", "c", "", "z", "é"),
        Array(true, true, true, true, true, true),
      ),
      WideInput.nullableDates(
        "d",
        Array(19782, 19783, 0, 19000, 19784, 0),
        Array(true, true, false, true, true, false),
      ),
      WideInput.nullableTimestamps(
        "ts",
        Array(1709251200000000L, 1709337600000000L, 1709424000000000L, 0L, 1641686400000000L, 0L),
        Array(true, true, true, false, true, false),
      ),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t)

  /** Date results: Scarlet yields `Cell.Date` day counts, DuckDB yields Int32 day counts. */
  private def dateAgree(
      sql: String,
      scarletRows: List[Vector[Cell]],
      duckDayRows: List[Vector[Int]],
  ): Unit =
    val (rows, _) = samePaths(sql, input)
    rows shouldBe scarletRows
    val duckRows = DuckConformance
      .query(sql, input)
      .map(_.map {
        case Cell.Int32(day) => day
        case Cell.Null => Int.MinValue
        case other => fail(s"unexpected DuckDB cell $other")
      })
    duckRows shouldBe duckDayRows

  "global min/max" should "agree with DuckDB over strings and timestamps" in {
    agreePaths(
      "select min(s), max(s) from t",
      List(Vector(Cell.Utf8(""), Cell.Utf8("é"))),
      input,
    )
    agreePaths(
      "select min(ts), max(ts) from t",
      List(Vector(Cell.Timestamp(1641686400000000L), Cell.Timestamp(1709424000000000L))),
      input,
    )
  }

  it should "agree with DuckDB over dates by day count" in {
    dateAgree(
      "select min(d), max(d) from t",
      List(Vector(Cell.Date(19000), Cell.Date(19784))),
      List(Vector(19000, 19784)),
    )
  }

  "grouped min/max" should "agree with DuckDB over strings, dates and timestamps" in {
    agreePaths(
      "select g, min(s), max(s) from t group by g order by g",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("a"), Cell.Utf8("b")),
        Vector(Cell.Int32(2), Cell.Utf8(""), Cell.Utf8("c")),
        Vector(Cell.Int32(3), Cell.Utf8("z"), Cell.Utf8("é")),
      ),
      input,
    )
    dateAgree(
      "select g, min(d), max(d) from t group by g order by g",
      List(
        Vector(Cell.Int32(1), Cell.Date(19782), Cell.Date(19783)),
        Vector(Cell.Int32(2), Cell.Date(19000), Cell.Date(19000)),
        Vector(Cell.Int32(3), Cell.Date(19784), Cell.Date(19784)),
      ),
      List(
        Vector(1, 19782, 19783),
        Vector(2, 19000, 19000),
        Vector(3, 19784, 19784),
      ),
    )
    agreePaths(
      "select g, min(ts), max(ts) from t group by g order by g",
      List(
        Vector(
          Cell.Int32(1),
          Cell.Timestamp(1709251200000000L),
          Cell.Timestamp(1709337600000000L),
        ),
        Vector(
          Cell.Int32(2),
          Cell.Timestamp(1709424000000000L),
          Cell.Timestamp(1709424000000000L),
        ),
        Vector(Cell.Int32(3), Cell.Timestamp(1641686400000000L), Cell.Timestamp(1641686400000000L)),
      ),
      input,
    )
  }

  it should "agree in HAVING over a string min" in {
    agreePaths(
      "select g, min(s) from t group by g having min(s) > 'a' order by g",
      List(Vector(Cell.Int32(3), Cell.Utf8("z"))),
      input,
    )
  }

  it should "agree on filtered min/max and min/max in a scalar subquery" in {
    agreePaths(
      "select min(s) from t where g = 3",
      List(Vector(Cell.Utf8("z"))),
      input,
    )
    dateAgree(
      "select min(d) from t where g = 2",
      List(Vector(Cell.Date(19000))),
      List(Vector(19000)),
    )
    agreePaths(
      "select id from t where s = (select min(s) from t) order by id",
      List(Vector(Cell.Int32(4))),
      input,
    )
  }
