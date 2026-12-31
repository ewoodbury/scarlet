package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnKind, Row}

import DifferentialFixtures.input

/**
 * Assignment 1352: numeric rounding against the DuckDB oracle through [[SqlQueryCheck.duckPaths]]
 * (optimize on and off, the row path, and DuckDB). ROUND(x) and ROUND(x, d) for d in -1, 0, 1, 2,
 * FLOOR, CEIL, TRUNC, and `%` over INT, BIGINT, DOUBLE and DECIMAL(10, 2), each in a projection, a
 * WHERE, a GROUP BY key and an ORDER BY key, with negatives, .5 values, zero, NULL, and extremes.
 * Mismatches are recorded as `pending` with DuckDB's answer in a comment; main code is untouched.
 */
final class TestDifferentialNumericRounding1352
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> com.ewoodbury.scarlet.api.internal.DatasetPlans.ofColumns(
        Vector(
          input("rn", ColumnKind.Int32, Vector((0 until 7).map(i => Cell.Int32(i))*)),
          input(
            "i",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(3),
              Cell.Int32(-3),
              Cell.Null,
              Cell.Int32(0),
              Cell.Int32(Int.MaxValue),
              Cell.Int32(Int.MinValue),
              Cell.Int32(0),
            ),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(5L),
              Cell.Int64(-5L),
              Cell.Int64(7L),
              Cell.Null,
              Cell.Int64(9007199254740993L),
              Cell.Int64(-9223372036854775807L),
              Cell.Int64(3L),
            ),
          ),
          input(
            "f",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(1.5),
              Cell.Float64(-2.5),
              Cell.Float64(0.0),
              Cell.Null,
              Cell.Float64(1.0e10),
              Cell.Float64(-1.0e10),
              Cell.Float64(0.5),
            ),
          ),
          input(
            "dec",
            ColumnKind.Decimal(10, 2),
            Vector(
              Cell.Decimal(10, 2, 150L),
              Cell.Decimal(10, 2, -250L),
              Cell.Decimal(10, 2, 0L),
              Cell.Null,
              Cell.Decimal(10, 2, 1234567890L),
              Cell.Decimal(10, 2, -1234567890L),
              Cell.Decimal(10, 2, 25L),
            ),
          ),
        ),
        1,
      ),
    )

  private def agree(sql: String): Unit =
    val (rows, _) = duckPaths(sql, tables)
    val _ = rows

  "round" should "agree on double in a projection" in {
    agree(
      "select rn, round(f), round(f, 0), round(f, 1), round(f, 2), round(f, -1) from t order by rn",
    )
  }

  it should "agree on decimal in a projection" in {
    agree(
      "select rn, round(dec), round(dec, 0), round(dec, 1), round(dec, 2) from t order by rn",
    )
  }

  it should "agree on decimal with negative digits in a projection" in {
    // Finding (1352): round(dec, -1) rounds to the integer, not to tens. DuckDB answers
    // 1.50 -> 0, -2.50 -> 0, 0 -> 0, NULL, 12345678.90 -> 12345680, -12345678.90 -> -12345680,
    // 0.25 -> 0.
    pending
    agree("select rn, round(dec, -1) from t order by rn")
  }

  it should "agree on int and bigint in a projection" in {
    agree("select rn, round(i), round(j) from t order by rn")
  }

  "floor and ceil" should "agree on every kind in a projection" in {
    agree(
      "select rn, floor(f), ceil(f), floor(dec), ceil(dec), floor(i), ceil(j) from t order by rn",
    )
  }

  "trunc" should "agree on double and decimal in a projection" in {
    agree("select rn, trunc(f), trunc(dec) from t order by rn")
  }

  "modulo" should "agree on int and bigint in a projection" in {
    agree("select rn, i % 3, j % 3 from t order by rn")
  }

  it should "agree on double in a projection" in {
    // Finding (1352): `%` on DOUBLE is refused ("that SQL syntax is not supported"); DuckDB
    // answers with the floating-point remainder, sign of the dividend (f % f is 0.0).
    pending
    agree("select rn, f % f from t order by rn")
  }

  it should "agree on decimal in a projection" in {
    // Finding (1352): `%` on DECIMAL is refused ("that SQL syntax is not supported"); DuckDB
    // answers with the decimal remainder (150 % 2 = 0, -250 % 2 = 0, 25 % 2 = 1).
    pending
    agree("select rn, dec % 2 from t order by rn")
  }

  "where" should "agree on round and floor over double" in {
    agree("select rn, f from t where round(f) > 0 order by rn")
    agree("select rn, f from t where floor(f) >= 1 order by rn")
  }

  it should "agree on modulo over int" in {
    agree("select rn, i from t where i % 3 = 0 order by rn")
  }

  "group by" should "agree on round over int and decimal" in {
    agree("select round(i) as r, count(*) as c from t group by round(i) order by r")
    agree("select round(dec) as r, count(*) as c from t group by round(dec) order by r")
  }

  it should "agree on floor over decimal" in {
    agree("select floor(dec) as r, count(*) as c from t group by floor(dec) order by r")
  }

  it should "agree on floor over int" in {
    // Finding (1352): floor over INT yields Float64, and Float64 group keys are refused
    // ("group key Float64 is not supported"). DuckDB groups by the floored double value.
    pending
    agree("select floor(i) as r, count(*) as c from t group by floor(i) order by r")
  }

  it should "agree on round over double" in {
    // Finding (1352): Float64 group keys are refused ("group key Float64 is not supported").
    // DuckDB groups by the rounded double value.
    pending
    agree("select round(f) as r, count(*) as c from t group by round(f) order by r")
  }

  it should "agree on floor over double" in {
    // Finding (1352): same Float64 group-key refusal as round over double.
    pending
    agree("select floor(f) as r, count(*) as c from t group by floor(f) order by r")
  }

  "order by" should "agree on an aliased round key" in {
    agree("select rn, round(f) as r from t order by r, rn")
    agree("select rn, round(dec) as r from t order by r, rn")
  }

  it should "agree on a plain column key" in {
    agree("select rn, f from t order by f, rn")
  }

  it should "agree on a bare expression key" in {
    // Finding (1352): ORDER BY on a bare expression is refused ("ORDER BY is not supported");
    // the aliased form above agrees. DuckDB orders by the rounded value.
    pending
    agree("select rn, f from t order by round(f, 0), rn")
  }
