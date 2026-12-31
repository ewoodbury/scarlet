package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1139: NULL propagation through scalar functions — one argument at a time, arithmetic,
 * string, date and conditional functions, then those results in `WHERE`, `GROUP BY` and
 * aggregates. Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row
 * path, and the DuckDB oracle).
 *
 * Fixture: id 1: xi=10, xl=100, s='ab', d=2.5, dt=2024-01-15; id 2: xi=NULL, xl=200, s='cd',
 * d=3.5, dt=2024-02-15; id 3: xi=30, xl=NULL, s=NULL, d=NULL, dt=NULL; id 4: xi=0, xl=0, s='',
 * d=0.0, dt=2023-12-31.
 */
final class TestNullPropagationFunctions1139 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(1)(
    WideInput.ints("id", Array(1, 2, 3, 4)),
    WideInput.nullableInts(
      "xi",
      Array(10, 0, 30, 0),
      Array(true, false, true, true),
    ),
    WideInput.nullableLongs(
      "xl",
      Array(100L, 200L, 0L, 0L),
      Array(true, true, false, true),
    ),
    WideInput.nullableStrings(
      "s",
      Array("ab", "cd", "x", ""),
      Array(true, true, false, true),
    ),
    WideInput.nullableDoubles(
      "d",
      Array(2.5, 3.5, 0.0, 0.0),
      Array(true, true, false, true),
    ),
    WideInput.nullableDates(
      "dt",
      Array(19737, 19768, 0, 19722),
      Array(true, true, false, true),
    ),
  )

  private def byId(sql: String, rows: List[Vector[Cell]]): Unit = agreePaths(sql, rows, input)

  "addition with a null" should "propagate null" in {
    byId(
      "select id, xi + 1 from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(11)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(31)),
        Vector(Cell.Int32(4), Cell.Int32(1)),
      ),
    )
  }

  "addition of two nullable columns" should "propagate either null" in {
    byId(
      "select id, xi + xl from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(110L)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int64(0L)),
      ),
    )
  }

  "multiplication of a null long" should "propagate null" in {
    byId(
      "select id, xl * 2 from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(200L)),
        Vector(Cell.Int32(2), Cell.Int64(400L)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int64(0L)),
      ),
    )
  }

  "integer division of a null" should "propagate null" in {
    byId(
      "select id, xi // 2 from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(5)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(15)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
      ),
    )
  }

  "abs of a null expression" should "propagate null" in {
    byId(
      "select id, abs(xi - 15) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(5)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(15)),
        Vector(Cell.Int32(4), Cell.Int32(15)),
      ),
    )
  }

  "upper of a null string" should "propagate null" in {
    byId(
      "select id, upper(s) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("AB")),
        Vector(Cell.Int32(2), Cell.Utf8("CD")),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Utf8("")),
      ),
    )
  }

  "length of a null string" should "propagate null" in {
    byId(
      "select id, length(s) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(0)),
      ),
    )
  }

  "coalesce of a null string" should "take the fallback, not the null" in {
    byId(
      "select id, coalesce(s, 'zz') from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("ab")),
        Vector(Cell.Int32(2), Cell.Utf8("cd")),
        Vector(Cell.Int32(3), Cell.Utf8("zz")),
        Vector(Cell.Int32(4), Cell.Utf8("")),
      ),
    )
  }

  "ifnull of a null int" should "take the fallback, not the null" in {
    byId(
      "select id, ifnull(xi, -1) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(-1)),
        Vector(Cell.Int32(3), Cell.Int32(30)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
      ),
    )
  }

  "nullif of a null int" should "propagate null" in {
    byId(
      "select id, nullif(xi, 10) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(30)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
      ),
    )
  }

  "round of a null double" should "propagate null" in {
    byId(
      "select id, round(d, 1) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Float64(2.5)),
        Vector(Cell.Int32(2), Cell.Float64(3.5)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Float64(0.0)),
      ),
    )
  }

  "extract year of a null date" should "propagate null" in {
    byId(
      "select id, extract(year from dt) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(2024)),
        Vector(Cell.Int32(2), Cell.Int32(2024)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(2023)),
      ),
    )
  }

  "extract month of a null date" should "propagate null" in {
    byId(
      "select id, extract(month from dt) from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(12)),
      ),
    )
  }

  "double multiplication of a null" should "propagate null" in {
    byId(
      "select id, d * 2.0 from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Float64(5.0)),
        Vector(Cell.Int32(2), Cell.Float64(7.0)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Float64(0.0)),
      ),
    )
  }

  "modulo of a null" should "propagate null" in {
    byId(
      "select id, xi % 7 from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(3)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(2)),
        Vector(Cell.Int32(4), Cell.Int32(0)),
      ),
    )
  }

  "a null expression in WHERE" should "exclude the null row" in {
    byId(
      "select id from t where xi + 1 > 5 order by id",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3))),
    )
  }

  "a null-propagating expression in GROUP BY" should "group the null together" in {
    byId(
      "select upper(s) as u, count(*) from t group by u order by u nulls last",
      List(
        Vector(Cell.Utf8(""), Cell.Int64(1L)),
        Vector(Cell.Utf8("AB"), Cell.Int64(1L)),
        Vector(Cell.Utf8("CD"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
    )
  }

  "an aggregate over a null-propagating expression" should "ignore null results" in {
    byId(
      "select count(xi + 1), sum(xi + 1) from t",
      List(Vector(Cell.Int64(3L), Cell.Int64(43L))),
    )
  }
