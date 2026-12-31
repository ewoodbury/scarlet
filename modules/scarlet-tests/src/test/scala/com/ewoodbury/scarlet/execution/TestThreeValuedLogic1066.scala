package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1066: three-valued AND, OR, NOT with NULLs. Three-valued logic over comparisons and
 * bare boolean columns in predicates agree with DuckDB (assignment 1431). `IS [NOT] TRUE/FALSE`,
 * boolean CASE tests and boolean sums are still refused by name, with DuckDB's expected rows
 * recorded in the assignment Results.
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

  it should "agree for bare boolean columns in predicates" in {
    // Bare boolean columns are predicates now (assignment 1431); a NULL operand stays
    // unknown, so rows 5, 6 and 7 drop out of every form below.
    agreePaths("select id from t where a and b order by id", ids(1), input)
    agreePaths("select id from t where a or b order by id", ids(1, 2, 3, 5), input)
    agreePaths("select id from t where not a order by id", ids(2, 4, 8), input)
    agreePaths("select id from t where not (a and b) order by id", ids(2, 3, 4, 8), input)
    agreePaths(
      "select id from t where (a and b) or (not a and not b) order by id",
      ids(1, 4),
      input,
    )
    agreeScalar("select count(*) from t where a", List(Cell.Int64(2)))
    // A single count of a Bool column agrees (see 1085); beside another count it is
    // still refused by name in SqlGroup.
    refused(
      "select count(a), count(b), count(*) from t",
      "count of Bool is not supported",
      input,
    )
  }

  it should "refuse IS TRUE/FALSE and boolean sums" in {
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
    // CASE tests on bare boolean columns take the arm when the test is true; a NULL
    // test falls through to the next arm.
    agreePaths(
      "select id, case when a then 1 when b then 2 else 3 end from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(3)),
        Vector(Cell.Int32(5), Cell.Int32(2)),
        Vector(Cell.Int32(6), Cell.Int32(3)),
        Vector(Cell.Int32(7), Cell.Int32(3)),
        Vector(Cell.Int32(8), Cell.Int32(3)),
      ),
      input,
    )
    agreePaths(
      "select id, case when a and b then 'both' when a then 'a' else 'other' end from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("both")),
        Vector(Cell.Int32(2), Cell.Utf8("other")),
        Vector(Cell.Int32(3), Cell.Utf8("a")),
        Vector(Cell.Int32(4), Cell.Utf8("other")),
        Vector(Cell.Int32(5), Cell.Utf8("other")),
        Vector(Cell.Int32(6), Cell.Utf8("other")),
        Vector(Cell.Int32(7), Cell.Utf8("other")),
        Vector(Cell.Int32(8), Cell.Utf8("other")),
      ),
      input,
    )
    refused("select sum(a) from t", "sum of Bool is not supported", input)
    refused("select sum(a and b) from t", "sum of Bool is not supported", input)
  }
