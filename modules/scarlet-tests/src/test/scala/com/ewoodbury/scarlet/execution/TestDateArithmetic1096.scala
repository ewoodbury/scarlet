package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1096: date plus and minus intervals and integer days. A date literal shifted by an
 * integer column agrees with DuckDB across the 2024 leap day. Date-column arithmetic, date
 * differences, literal-only date arithmetic, and every INTERVAL over a column are refused;
 * DuckDB's expected rows are recorded in the assignment Results.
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
        Vector(Cell.Int32(1), Cell.Int32(19783)),
        Vector(Cell.Int32(2), Cell.Int32(19784)),
        Vector(Cell.Int32(3), Cell.Int32(19782)),
      ),
      input,
    )
  }

  it should "refuse date-column arithmetic by integer days" in {
    refused("select id, d + 1 from t order by id", "does not apply to", input)
    refused("select id, d - 1 from t order by id", "does not apply to", input)
    refused("select id, d + 2 from t order by id", "does not apply to", input)
    refused("select id from t where d + 1 > d order by id", "does not apply to", input)
    refused("select id, d + 0 from t order by id", "does not apply to", input)
    refused(
      "select id from t where d + 1 >= date '2024-03-02' order by id",
      "does not apply to",
      input,
    )
    refused("select id, d - e from t order by id", "does not apply to", input)
    refused("select id, e - d from t order by id", "does not apply to", input)
    refused(
      "select d + 1, count(*) from t group by d + 1 order by 1",
      "group key Date is not supported",
      input,
    )
    refused("select id, -d from t order by id", "a column is not supported", input)
  }

  it should "refuse INTERVAL expressions" in {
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

  it should "refuse literal-only date arithmetic" in {
    refused("select date '2024-02-29' + 1", "that SQL syntax is not supported", input)
    refused("select date '2024-02-29' - 1", "that SQL syntax is not supported", input)
    refused(
      "select date '2024-03-01' - date '2024-02-29'",
      "that SQL syntax is not supported",
      input,
    )
    refused("select date '2024-02-29' + interval 1 day", "that SQL syntax is not supported", input)
  }
