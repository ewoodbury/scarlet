package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*

import DifferentialFixtures.input

/**
  * Assignment 1368: searched and simple CASE inside SUM, AVG, COUNT, MIN and MAX against the
  * DuckDB oracle through [[SqlQueryCheck.duckPaths]] (optimize on and off, the row path, and
  * DuckDB), with and without ELSE, ELSE NULL, a NULL branch, branches mixing INT, BIGINT,
  * DECIMAL(12, 2) and DOUBLE, grouped and ungrouped, over an empty group, in HAVING, and over
  * a join. Ungrouped queries carry a second aggregate so they return a row set, not a scalar
  * `QueryResult.Value`. Mismatches are recorded as `pending` with DuckDB's answer in a comment;
  * main code is untouched.
  */
final class TestDifferentialCaseAggregates1368 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          input("rn", ColumnKind.Int32, Vector((0 until 8).map(i => Cell.Int32(i))*)),
          input("g", ColumnKind.Int32, Vector(1, 1, 2, 2, 3, 3, 1, 2).map(Cell.Int32(_))),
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
            ColumnKind.Decimal(12, 2),
            Vector(
              Cell.Decimal(12, 2, 100L),
              Cell.Decimal(12, 2, 250L),
              Cell.Decimal(12, 2, 300L),
              Cell.Decimal(12, 2, -150L),
              Cell.Null,
              Cell.Decimal(12, 2, 0L),
              Cell.Decimal(12, 2, 1000L),
              Cell.Decimal(12, 2, 250L),
            ),
          ),
        ),
        1,
      ),
      "u" -> DatasetPlans.ofColumns(
        Vector(
          input("key", ColumnKind.Int32, Vector(1, 2, 3).map(Cell.Int32(_))),
          input("w", ColumnKind.Int32, Vector(10, 20, 30).map(Cell.Int32(_))),
        ),
        1,
      ),
    )

  private def agree(sql: String): Unit =
    val (rows, _) = duckPaths(sql, tables)
    val _ = rows

  "sum over a searched case" should "agree with and without else" in {
    agree("select sum(case when i > 1 then i end), count(*) from t")
    agree("select sum(case when i > 1 then i else 0 end), count(*) from t")
    agree("select sum(case when i > 1 then i else null end), count(*) from t")
  }

  it should "agree on an empty group" in {
    agree("select sum(case when i > 1 then i else null end), count(*) from t where g = 99")
  }

  it should "agree grouped" in {
    agree(
      "select g, sum(case when i > 1 then i else 0 end) as s, count(*) as n " +
        "from t group by g order by g",
    )
  }

  it should "agree with a bigint and a decimal branch" in {
    agree("select sum(case when i > 1 then j else 0 end), count(*) from t")
    agree("select sum(case when i > 1 then dec else 0 end), count(*) from t")
  }

  it should "agree with a double branch and no else" in {
    agree("select sum(case when i > 1 then f end), count(*) from t")
  }

  it should "agree with a double branch and an else" in {
    // Finding (1368): SUM over a CASE whose ELSE changes the kind to DOUBLE is refused
    // ("CASE is not supported"). DuckDB answers 18.0 for `else 0` and 22.0 for `else 1.0`.
    pending
    agree("select sum(case when i > 1 then f else 0 end), count(*) from t")
    agree("select sum(case when i > 1 then f else 1.0 end), count(*) from t")
  }

  it should "agree with a decimal branch and a double else" in {
    // Finding (1368): same kind-changing ELSE refusal. DuckDB answers 24 (decimal).
    pending
    agree("select sum(case when i > 1 then dec else 1.5 end), count(*) from t")
  }

  it should "agree with a null branch" in {
    agree("select sum(case when i > 1 then null else i end), count(*) from t")
    agree("select sum(case when i > 1 then 1.5 else i end), count(*) from t")
    agree("select sum(case when i > 1 then 1.5 else 2 end), count(*) from t")
  }

  "sum over a simple case" should "agree with and without else" in {
    agree("select sum(case i when 1 then 10 when 2 then 20 else 30 end), count(*) from t")
    agree("select sum(case i when 1 then 10 when 2 then 20 end), count(*) from t")
  }

  "avg over a case" should "agree ungrouped and grouped" in {
    agree("select avg(case when i > 1 then i else 0 end), count(*) from t")
    agree("select avg(case when i > 1 then dec end), count(*) from t")
    agree(
      "select g, avg(case when i > 1 then f end) as a, count(*) as n " +
        "from t group by g order by g",
    )
  }

  "count over a case" should "agree with and without an else" in {
    agree("select count(case when i > 1 then i end), count(*) from t")
    agree("select count(case when i > 1 then i else null end), count(*) from t")
  }

  "min and max over a case" should "agree on int and decimal" in {
    agree(
      "select min(case when i > 1 then i else 0 end), max(case when i > 1 then i else 0 end), " +
        "count(*) from t",
    )
    agree(
      "select min(case when i > 1 then dec else 0 end), max(case when i > 1 then dec else 0 end), " +
        "count(*) from t",
    )
  }

  "case in a projection" should "agree with an else null" in {
    agree("select case when i > 1 then 'yes' else null end from t order by rn")
  }

  "having over a case aggregate" should "agree" in {
    // Finding (1368): HAVING over a CASE aggregate is refused in both forms ("that SQL syntax
    // is not supported" for the alias, "that function is not supported" for the full
    // expression). DuckDB answers only group 1 (sum 12).
    pending
    agree(
      "select g, sum(case when i > 1 then i else 0 end) as s from t group by g " +
        "having sum(case when i > 1 then i else 0 end) > 5 order by g",
    )
    agree(
      "select g, sum(case when i > 1 then i else 0 end) as s from t group by g " +
        "having s > 5 order by g",
    )
  }

  "case over a join" should "agree" in {
    agree("select sum(case when i > 1 then w else 0 end), count(*) from t join u on g = key")
  }
