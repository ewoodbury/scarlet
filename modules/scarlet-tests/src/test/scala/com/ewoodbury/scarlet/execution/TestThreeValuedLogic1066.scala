package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1066: three-valued AND, OR, NOT with NULLs. Three-valued logic over comparisons, bare
 * boolean columns in predicates, and boolean CASE conditions agree with DuckDB.
 * `IS [NOT] TRUE/FALSE` and boolean aggregates stay refused by name.
 */
final class TestThreeValuedLogic1066 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableBools(
        "a",
        Array(true, false, true, false, true, false, true, false),
        Array(true, true, true, true, false, false, false, true),
      ),
      WideInput.nullableBools(
        "b",
        Array(true, true, false, false, true, true, false, false),
        Array(true, true, true, true, true, false, false, false),
      ),
      WideInput.nullableInts(
        "x",
        Array(10, 20, 30, 0, 50, 60, 70, 80),
        Array(true, true, true, false, true, true, false, true),
      ),
      WideInput.nullableInts(
        "y",
        Array(10, 20, 0, 40, 50, 0, 70, 80),
        Array(true, true, false, true, true, false, true, true),
      ),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t)

  private def ids(values: Int*): List[Vector[Cell]] = values.map(v => Vector(Cell.Int32(v))).toList

  /** A scalar aggregate on the optimize-on, optimize-off and row paths, against DuckDB. */
  private def agreeScalar(sql: String, expected: List[Cell]): Unit =
    val saved = com.ewoodbury.scarlet.core.internal.EngineConfig.get
    try
      for optimize <- List(true, false); columnar <- List(true, false) do
        com.ewoodbury.scarlet.core.internal.EngineConfig.set(
          saved.copy(optimize = optimize, columnarExecution = columnar),
        )
        com.ewoodbury.scarlet.sql.Sql.run(sql, input) match
          case com.ewoodbury.scarlet.sql.QueryResult.Value(Some(value), _) =>
            List(Cell.Int64(value)) shouldBe expected
          case com.ewoodbury.scarlet.sql.QueryResult.Rows(rows) =>
            rows.collect().toList.map(_.cells) shouldBe List(expected)
          case other => fail(s"expected a scalar for $sql, found $other")
    finally
      com.ewoodbury.scarlet.core.internal.EngineConfig.set(saved)
    DuckConformance.query(sql, input) shouldBe List(expected)

  "three-valued logic over comparisons" should "agree with DuckDB" in {
    agreePaths("select id from t where x = y order by id", ids(1, 2, 5, 8), input)
    agreePaths("select id from t where x <> y order by id", List.empty, input)
    agreePaths(
      "select id from t where x = y or x is null or y is null order by id",
      ids(1, 2, 3, 4, 5, 6, 7, 8),
      input,
    )
    agreePaths("select id from t where not (x = y) order by id", List.empty, input)
    agreePaths("select id from t where x > 15 and y > 15 order by id", ids(2, 5, 8), input)
    agreePaths(
      "select id from t where x > 15 or y > 15 order by id",
      ids(2, 3, 4, 5, 6, 7, 8),
      input,
    )
    agreePaths("select id from t where not (x > 15) order by id", ids(1), input)
    agreePaths("select id from t where a is null order by id", ids(5, 6, 7), input)
    agreePaths("select id from t where a is not null order by id", ids(1, 2, 3, 4, 8), input)
  }

  it should "agree with DuckDB on bare boolean columns in predicates" in {
    // A NULL operand stays unknown.
    duckPaths("select id from t where a and b order by id", input)
    duckPaths("select id from t where a or b order by id", input)
    duckPaths("select id from t where not a order by id", input)
    duckPaths("select id from t where not (a and b) order by id", input)
    duckPaths("select id from t where (a and b) or (not a and not b) order by id", input)
    agreeScalar("select count(*) from t where a", List(Cell.Int64(2)))
  }

  it should "refuse the forms of a boolean column that SQL does not have yet" in {
    refused(
      "select id from t where a is true order by id",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select id from t where a is not true order by id",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select id from t where a is false order by id",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select id from t where a is not false order by id",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select count(*) from t where a is true",
      "that SQL syntax is not supported",
      input,
    )
  }

  it should "agree with DuckDB on boolean columns as CASE conditions" in {
    duckPaths(
      "select id, case when a then 1 when b then 2 else 3 end from t order by id",
      input,
    )
    duckPaths(
      "select id, case when a and b then 'both' when a then 'a' else 'other' end from t order by id",
      input,
    )
  }

  it should "count the rows where a boolean column is true" in {
    duckPaths("select id, count(*) as n from t where a group by id order by id", input)
  }

  it should "refuse boolean aggregates" in {
    refused("select count(a), count(b), count(*) from t", "count of Bool is not supported", input)
    refused("select sum(a) from t", "sum of Bool is not supported", input)
    refused("select sum(a and b) from t", "sum of Bool is not supported", input)
  }
