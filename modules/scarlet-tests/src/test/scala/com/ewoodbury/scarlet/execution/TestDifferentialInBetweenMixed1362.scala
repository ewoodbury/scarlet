package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*

import DifferentialFixtures.input

/**
 * Assignment 1362: `IN` / `NOT IN` / `BETWEEN` / `NOT BETWEEN` with mixed numeric types and NULLs
 * against the DuckDB oracle through [[SqlQueryCheck.duckPaths]] (optimize on and off, the row
 * path, and DuckDB), in `WHERE`, `CASE` and `HAVING`. INT, BIGINT, DOUBLE and DECIMAL(10, 2)
 * columns, lists mixing literal types, lists including NULL, single-element lists, and reversed
 * bounds. Mismatches are recorded as `pending` with DuckDB's answer in a comment; main code is
 * untouched.
 */
final class TestDifferentialInBetweenMixed1362
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          input("rn", ColumnKind.Int32, Vector((0 until 8).map(i => Cell.Int32(i))*)),
          input(
            "i",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Int32(-1),
              Cell.Null,
              Cell.Int32(0),
              Cell.Int32(10),
              Cell.Int32(2),
            ),
          ),
          input(
            "j",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(1L),
              Cell.Int64(2L),
              Cell.Int64(3L),
              Cell.Int64(-1L),
              Cell.Null,
              Cell.Int64(0L),
              Cell.Int64(10L),
              Cell.Int64(2L),
            ),
          ),
          input(
            "f",
            ColumnKind.Float64,
            Vector(
              Cell.Float64(1.0),
              Cell.Float64(2.5),
              Cell.Float64(3.0),
              Cell.Float64(-1.5),
              Cell.Null,
              Cell.Float64(0.0),
              Cell.Float64(10.0),
              Cell.Float64(2.5),
            ),
          ),
          input(
            "dec",
            ColumnKind.Decimal(10, 2),
            Vector(
              Cell.Decimal(10, 2, 100L),
              Cell.Decimal(10, 2, 250L),
              Cell.Decimal(10, 2, 300L),
              Cell.Decimal(10, 2, -150L),
              Cell.Null,
              Cell.Decimal(10, 2, 0L),
              Cell.Decimal(10, 2, 1000L),
              Cell.Decimal(10, 2, 250L),
            ),
          ),
        ),
        1,
      ),
    )

  private def agree(sql: String): Unit =
    val (rows, _) = duckPaths(sql, tables)
    val _ = rows

  "in" should "agree on int and bigint with same-kind lists" in {
    agree("select rn, i from t where i in (1, 2, 3) order by rn")
    agree("select rn, j from t where j in (1, 2, 3) order by rn")
  }

  it should "agree on double and decimal with mixed literal types" in {
    agree("select rn, f from t where f in (1, 2.5, 3) order by rn")
    agree("select rn, dec from t where dec in (1.00, 2.5, 3.00) order by rn")
  }

  it should "agree on int with a double literal in the list" in {
    // Finding (1362): a DOUBLE literal in an INT/BIGINT IN list is refused ("that SQL syntax
    // is not supported" in SqlIn). DuckDB answers rn 0 (1) and rn 2 (3) for both columns; the
    // 2.5 element matches neither. BETWEEN with double bounds on INT works (see below).
    pending
    agree("select rn, i from t where i in (1, 2.5, 3) order by rn")
    agree("select rn, j from t where j in (1, 2.5, 3) order by rn")
  }

  it should "agree with a single element" in {
    agree("select rn, i from t where i in (2) order by rn")
    agree("select rn, f from t where f in (2.5) order by rn")
    agree("select rn, dec from t where dec in (2.50) order by rn")
  }

  it should "agree on int and bigint with a casted element" in {
    // Finding (1362): `3::bigint` is refused ("that SQL syntax is not supported"). DuckDB
    // answers rn 0 (i=1) and rn 2 (i=3) for both columns; the 2.5 element matches neither.
    pending
    agree("select rn, i from t where i in (1, 2.5, 3::bigint) order by rn")
    agree("select rn, j from t where j in (1, 2.5, 3::bigint) order by rn")
  }

  it should "agree on decimal with a casted element" in {
    // Finding (1362): `3::decimal(10, 2)` is refused ("CAST is not supported"). DuckDB
    // answers rn 0 (1.00), 1 and 7 (2.50), and 2 (3.00).
    pending
    agree("select rn, dec from t where dec in (1.00, 2.5, 3::decimal(10, 2)) order by rn")
  }

  it should "agree when the list includes NULL" in {
    agree("select rn, i from t where i in (1, null, 3) order by rn")
    agree("select rn, f from t where f in (1.0, null, 3.0) order by rn")
  }

  "not in" should "agree on int and double" in {
    agree("select rn, i from t where i not in (1, 2, 3) order by rn")
    agree("select rn, f from t where f not in (1.0, 2.5) order by rn")
  }

  it should "yield no rows when the list includes NULL" in {
    // Three-valued logic: a non-match is UNKNOWN against the NULL, so no row qualifies.
    agree("select rn, i from t where i not in (1, null, 3) order by rn")
    agree("select rn, dec from t where dec not in (1.00, null) order by rn")
  }

  "between" should "agree on int with int bounds" in {
    agree("select rn, i from t where i between 1 and 3 order by rn")
    agree("select rn, j from t where j between 1 and 3 order by rn")
  }

  it should "agree on int with double bounds" in {
    agree("select rn, i from t where i between 1.5 and 3.5 order by rn")
    agree("select rn, j from t where j between -0.5 and 3.5 order by rn")
  }

  it should "agree on double and decimal" in {
    agree("select rn, f from t where f between 1.0 and 2.5 order by rn")
    agree("select rn, dec from t where dec between 1.00 and 2.50 order by rn")
    agree("select rn, dec from t where dec between -1.50 and 0.00 order by rn")
  }

  it should "agree with reversed bounds" in {
    agree("select rn, i from t where i between 3 and 1 order by rn")
    agree("select rn, f from t where f between 2.5 and 1.0 order by rn")
  }

  "not between" should "agree on int and double" in {
    agree("select rn, i from t where i not between 1 and 3 order by rn")
    agree("select rn, f from t where f not between 1.0 and 2.5 order by rn")
    agree("select rn, dec from t where dec not between 1.00 and 2.50 order by rn")
  }

  "case" should "agree on in and between in the condition" in {
    agree("select rn, case when i in (1, 2) then 'hit' else 'miss' end from t order by rn")
    agree("select rn, case when dec between 1.00 and 2.50 then 1 else 0 end from t order by rn")
  }

  "having" should "agree on a grouped case over in" in {
    agree(
      "select case when i in (1, 2) then 1 else 0 end as c, count(*) as n " +
        "from t group by c having c > 0 order by c",
    )
    agree(
      "select case when f between 1.0 and 2.5 then 1 else 0 end as c, count(*) as n " +
        "from t group by c having c = 1 order by c",
    )
  }

  "combined" should "agree on between over two columns" in {
    agree("select rn, i from t where i between 1 and 3 and j between 1 and 3 order by rn")
  }
