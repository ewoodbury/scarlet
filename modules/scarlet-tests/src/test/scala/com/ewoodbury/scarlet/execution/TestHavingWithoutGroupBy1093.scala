package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1093: HAVING without GROUP BY and aggregates in ORDER BY with no GROUP BY. Plain
 * global aggregates agree with DuckDB, as does ORDER BY on a single aggregate (1209). HAVING on a
 * global aggregate is still refused in lead-owned `SqlGroup`; DuckDB's expected rows are recorded
 * in the assignment Results.
 */
final class TestHavingWithoutGroupBy1093 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("v", Array(10, 20, 30, 0), Array(true, true, true, false)),
      WideInput.ints("w", Array(1, 2, 3, 4)),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("w", Array.empty[Int]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "empty" -> empty)

  /** A global single aggregate: Scarlet's `Value` against DuckDB's one row. */
  private def scalar(sql: String, expected: Option[Long]): Unit =
    Sql.run(sql, input) match
      case QueryResult.Value(value, _) =>
        value shouldBe expected
        DuckConformance.query(sql, input) shouldBe List(
          Vector(expected.map(v => Cell.Int64(v)).getOrElse(Cell.Null)),
        )
      case QueryResult.Rows(_) => fail(s"$sql returned rows, expected a scalar")

  "global aggregates without HAVING" should "agree with DuckDB" in {
    scalar("select count(*) from t", Some(4L))
    scalar("select sum(v) from t", Some(60L))
    scalar("select count(*) from empty", Some(0L))
  }

  it should "refuse HAVING without GROUP BY" in {
    refused(
      "select count(*) from t having count(*) > 2",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select count(*) from t having count(*) > 10",
      "that SQL syntax is not supported",
      input,
    )
    refused("select sum(v) from t having sum(v) > 10", "that SQL syntax is not supported", input)
    refused("select sum(v) from t having sum(v) > 100", "that SQL syntax is not supported", input)
    refused(
      "select count(*) from t having count(*) > 2 and sum(v) > 10",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select count(*) from empty having count(*) = 0",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select sum(v) from empty having sum(v) is null",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select count(*) from t where w > 100 having count(*) = 0",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select count(*) from t having count(*) + 1 > 4",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select count(v), count(*) from t having count(v) < count(*)",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select count(*) from t having count(*) > 0 or count(*) = 0",
      "that SQL syntax is not supported",
      input,
    )
    refused("select max(v) from t having max(v) > 20", "that SQL syntax is not supported", input)
    refused("select count(*) from t having avg(v) > 10", "that SQL syntax is not supported", input)
  }

  it should "agree on ORDER BY on an aggregate with no GROUP BY" in {
    agreePaths(
      "select count(*) from t order by count(*) desc",
      List(Vector(Cell.Int64(4L))),
      input,
    )
    agreePaths(
      "select sum(v) from t order by sum(v) desc",
      List(Vector(Cell.Int64(60L))),
      input,
    )
  }
