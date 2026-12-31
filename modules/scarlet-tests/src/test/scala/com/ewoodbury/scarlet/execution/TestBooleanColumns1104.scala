package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1104: boolean columns in groups, aggregates and ordering. A plain projection agrees
 * with DuckDB, and so do ORDER BY sorts on a boolean (false before true, NULLs last by default).
 * Every other boolean-specific use — GROUP BY, MIN/MAX, BOOL_AND/BOOL_OR, and distinct-from
 * comparisons — is still refused in lead-owned `SqlGroup` / `SqlOrder` / `SqlPred`; DuckDB's
 * expected rows are recorded in the assignment Results. Comparisons with `true` / `false` and bare
 * boolean predicates now agree with DuckDB (assignment 1431).
 */
final class TestBooleanColumns1104 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.nullableBools(
        "flag",
        Array(true, false, true, false, true, false),
        Array(true, true, true, true, false, true),
      ),
      WideInput.ints("v", Array(10, 20, 30, 40, 50, 60)),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t)

  "a plain projection" should "agree with DuckDB" in {
    agreePaths(
      "select id, flag from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(2), Cell.Bool(false)),
        Vector(Cell.Int32(3), Cell.Bool(true)),
        Vector(Cell.Int32(4), Cell.Bool(false)),
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(6), Cell.Bool(false)),
      ),
      input,
    )
  }

  it should "refuse grouping by a boolean" in {
    refused(
      "select flag, count(*) from t group by flag order by flag",
      "group key Bool is not supported",
      input,
    )
    refused(
      "select sum(v) from t group by flag order by flag",
      "group key Bool is not supported",
      input,
    )
  }

  it should "order by a boolean, false before true, NULLs last" in {
    agreePaths(
      "select id, flag from t order by flag",
      List(
        Vector(Cell.Int32(2), Cell.Bool(false)),
        Vector(Cell.Int32(4), Cell.Bool(false)),
        Vector(Cell.Int32(6), Cell.Bool(false)),
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(3), Cell.Bool(true)),
        Vector(Cell.Int32(5), Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select id, flag from t order by flag desc",
      List(
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(3), Cell.Bool(true)),
        Vector(Cell.Int32(2), Cell.Bool(false)),
        Vector(Cell.Int32(4), Cell.Bool(false)),
        Vector(Cell.Int32(6), Cell.Bool(false)),
        Vector(Cell.Int32(5), Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select id, flag from t order by flag asc nulls last",
      List(
        Vector(Cell.Int32(2), Cell.Bool(false)),
        Vector(Cell.Int32(4), Cell.Bool(false)),
        Vector(Cell.Int32(6), Cell.Bool(false)),
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(3), Cell.Bool(true)),
        Vector(Cell.Int32(5), Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select flag from t order by 1",
      List(
        Vector(Cell.Bool(false)),
        Vector(Cell.Bool(false)),
        Vector(Cell.Bool(false)),
        Vector(Cell.Bool(true)),
        Vector(Cell.Bool(true)),
        Vector(Cell.Null),
      ),
      input,
    )
    agreePaths(
      "select id, flag from t order by flag asc nulls first",
      List(
        Vector(Cell.Int32(5), Cell.Null),
        Vector(Cell.Int32(2), Cell.Bool(false)),
        Vector(Cell.Int32(4), Cell.Bool(false)),
        Vector(Cell.Int32(6), Cell.Bool(false)),
        Vector(Cell.Int32(1), Cell.Bool(true)),
        Vector(Cell.Int32(3), Cell.Bool(true)),
      ),
      input,
    )
  }

  it should "count non-null booleans and refuse other boolean aggregates" in {
    Sql.run("select count(flag) from t", input) match
      case QueryResult.Value(Some(value: Number), _) => value.longValue() shouldBe 5L
      case other => fail(s"expected a count of non-null flags, got $other")
    refused("select min(flag), max(flag) from t", "min of Bool is not supported", input)
    refused("select bool_and(flag) from t", "that function is not supported", input)
    refused("select bool_or(flag) from t", "that function is not supported", input)
  }

  it should "agree for boolean comparisons with literals (1431)" in {
    agreePaths(
      "select id from t where flag = true order by id",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(3))),
      input,
    )
    agreePaths(
      "select id from t where flag <> true order by id",
      List(Vector(Cell.Int32(2)), Vector(Cell.Int32(4)), Vector(Cell.Int32(6))),
      input,
    )
  }

  it should "refuse boolean distinct-from comparisons" in {
    refused(
      "select id from t where flag is distinct from true order by id",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select id from t where flag is not distinct from true order by id",
      "that SQL syntax is not supported",
      input,
    )
  }
