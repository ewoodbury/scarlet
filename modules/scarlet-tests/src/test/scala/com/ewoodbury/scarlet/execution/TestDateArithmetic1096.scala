package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1096: date plus and minus intervals and integer days. A date literal shifted by an
 * integer column agrees with DuckDB across the 2024 leap day. Date-column arithmetic, date
 * differences and literal date arithmetic agree with DuckDB. A literal day interval stays a date.
 * DuckDB returns a timestamp at that midnight. An interval over a column stays refused.
 */
final class TestDateArithmetic1096 extends AnyFlatSpec with SqlQueryCheck:

  // 19782 = 2024-02-29, 19783 = 2024-03-01, 19784 = 2024-03-02, 19000 = 2022-01-16
  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.nullableDates(
        "d",
        Array(19782, 19783, 19784, 0, 19000),
        Array(true, true, true, false, true),
      ),
      WideInput.nullableDates(
        "e",
        Array(19782, 19783, 19784, 0, 19001),
        Array(true, true, true, false, true),
      ),
    ),
    1,
  )

  private val n: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.ints("id", Array(1, 2, 3)), WideInput.ints("k", Array(1, 2, 0))),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "n" -> n)

  "date literal plus an integer column" should "agree with DuckDB across the leap day" in {
    agreePaths(
      "select id, date '2024-02-29' + k from n order by id",
      List(
        Vector(Cell.Int32(1), Cell.Date(19783)),
        Vector(Cell.Int32(2), Cell.Date(19784)),
        Vector(Cell.Int32(3), Cell.Date(19782)),
      ),
      input,
    )
  }

  "a date column plus or minus whole days" should "agree with DuckDB" in {
    Vector(
      "select id, d + 1 as r from t order by id",
      "select id, 1 + d as r from t order by id",
      "select id, d - 1 as r from t order by id",
      "select id, d + 0 as r from t order by id",
      "select id, d - 800000 as r from t order by id",
      "select id, d + id as r from t order by id",
      "select id from t where d + 1 > d order by id",
      "select id from t where d + 1 >= date '2024-03-02' order by id",
      "select id from t where cast(d as date) < cast('2024-03-02' as date) order by id",
      "select id from t where cast(d as date) >= '2024-03-01' order by id",
    ).foreach(sql => withClue(sql)(duckPaths(sql, input)))
  }

  "a date minus a date" should "be the days between them, as in DuckDB" in {
    duckPaths("select id, d - e as r from t order by id", input)
    duckPaths("select id, e - d as r from t order by id", input)
    duckPaths("select id, d - date '1960-02-29' as r from t order by id", input)
    duckPaths("select id, date '2024-06-01' - d as r from t order by id", input)
  }

  "a group by a moved date, and a negative date" should "be refused by name" in {
    refused(
      "select d + 1, count(*) from t group by d + 1 order by 1",
      "group key Date is not supported",
      input,
    )
    refused("select id, -d from t order by id", "a column is not supported", input)
  }

  "a date column" should "refuse INTERVAL expressions" in {
    refused(
      "select id, d + interval 1 day from t order by id",
      "an interval is not supported",
      input,
    )
    refused(
      "select id, d + interval 2 days from t order by id",
      "an interval is not supported",
      input,
    )
    refused(
      "select id, d - interval 1 day from t order by id",
      "an interval is not supported",
      input,
    )
    refused(
      "select id, d + interval 1 month from t order by id",
      "an interval is not supported",
      input,
    )
  }

  it should "agree with DuckDB on literal date arithmetic" in {
    val _ = duckPaths("select date '2024-02-29' + 1", input)
    val _ = duckPaths("select date '2024-02-29' - 1", input)
    val _ = duckPaths("select date '2024-03-01' - date '2024-02-29'", input)
  }

  it should "fold a literal day interval to the next midnight timestamp" in {
    val sql = "select date '2024-02-29' + interval 1 day"
    val (columnar, _) = samePaths(sql, input)
    // DuckDB returns a timestamp at the same midnight, so the fold does too.
    columnar shouldBe List(Vector(Cell.Timestamp(1709251200000000L)))
    DuckConformance.query(sql, input) shouldBe List(Vector(Cell.Timestamp(1709251200000000L)))
  }
