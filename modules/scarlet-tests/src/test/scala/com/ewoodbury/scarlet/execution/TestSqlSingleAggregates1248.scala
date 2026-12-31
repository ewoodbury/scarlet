package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1248: a single COUNT counts every non-NULL value, and a single MIN/MAX over Utf8,
 * Date, Timestamp and Time agrees with DuckDB.
 */
final class TestSqlSingleAggregates1248 extends AnyFlatSpec with SqlQueryCheck:

  private def allTrue(n: Int): Array[Boolean] = Array.fill(n)(true)

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.ints("g", Array(1, 1, 2, 2, 3, 3)),
      WideInput.nullableStrings(
        "s",
        Array("b", "a", "c", "", "z", "é"),
        allTrue(6),
      ),
      WideInput.nullableDates(
        "d",
        Array(19782, 19783, 0, 19000, 19784, 0),
        Array(true, true, false, true, true, false),
      ),
      WideInput.nullableTimestamps(
        "ts",
        Array(
          1709251200000000L, 1709337600000000L, 1709424000000000L, 0L, 1641686400000000L, 0L,
        ),
        Array(true, true, true, false, true, false),
      ),
      WideInput.nullableTimes(
        "tm",
        Array(43200000000L, 3723000000L, 86399999999L, 0L, 3723500000L, 0L),
        Array(true, true, true, false, true, false),
      ),
      WideInput.nullableBools(
        "flag",
        Array(true, false, true, false, true, false),
        Array(true, true, true, true, false, true),
      ),
      WideInput.nullableDoubles(
        "x",
        Array(Double.NaN, 1.5, Double.NegativeInfinity, 9.9, Double.NaN, 2.0),
        allTrue(6),
      ),
    ),
    1,
  )

  private val allNull: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2)),
      WideInput.nullableStrings("s", Array("a", "b"), Array(false, false)),
      WideInput.nullableDates("d", Array(19782, 19783), Array(false, false)),
      WideInput.nullableDoubles("x", Array(1.0, 2.0), Array(false, false)),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "n" -> allNull)

  private def countAgree(sql: String, expected: Long): Unit =
    Sql.run(sql, input) match
      case QueryResult.Value(Some(value: Number), _) => value.longValue() shouldBe expected
      case other => fail(s"expected a scalar count for $sql, got $other")
    DuckConformance.query(sql, input).headOption.flatMap(_.headOption) match
      case Some(Cell.Int64(duck)) => duck shouldBe expected
      case Some(Cell.Int32(duck)) => duck.toLong shouldBe expected
      case other => fail(s"unexpected DuckDB count for $sql: $other")

  "a single count of a double column" should "count every non-null value, nan included" in {
    countAgree("select count(x) from t", 6L)
  }

  it should "count every non-null boolean" in {
    countAgree("select count(flag) from t", 5L)
  }

  it should "give zero over all-null input" in {
    countAgree("select count(x) from n", 0L)
    countAgree("select count(s) from n", 0L)
  }

  "a single min or max of text" should "agree with DuckDB, filtered and unfiltered" in {
    agreePaths(
      "select min(s) from t where g = 3",
      List(Vector(Cell.Utf8("z"))),
      input,
    )
    agreePaths(
      "select max(s) from t where g = 3",
      List(Vector(Cell.Utf8("é"))),
      input,
    )
    agreePaths(
      "select min(s), max(s) from t",
      List(Vector(Cell.Utf8(""), Cell.Utf8("é"))),
      input,
    )
  }

  "a single min or max of a date" should "agree across the execution paths" in {
    samePaths("select min(d) from t where g = 1", input)._1 shouldBe List(Vector(Cell.Date(19782)))
    samePaths("select max(d) from t where g = 1", input)._1 shouldBe List(Vector(Cell.Date(19783)))
  }

  "a single min or max of a timestamp" should "agree with DuckDB" in {
    agreePaths(
      "select min(ts) from t",
      List(Vector(Cell.Timestamp(1641686400000000L))),
      input,
    )
    agreePaths(
      "select max(ts) from t",
      List(Vector(Cell.Timestamp(1709424000000000L))),
      input,
    )
  }

  "a single min or max of a time" should "agree across the execution paths" in {
    samePaths("select min(tm) from t", input)._1 shouldBe List(Vector(Cell.Time(3723000000L)))
    samePaths("select max(tm) from t", input)._1 shouldBe List(Vector(Cell.Time(86399999999L)))
  }

  "a single min or max over all-null input" should "give null" in {
    samePaths("select min(s) from n", input)._1 shouldBe List(Vector(Cell.Null))
    samePaths("select min(d) from n", input)._1 shouldBe List(Vector(Cell.Null))
  }

  "a single min or max over empty input" should "give zero counts and null extrema" in {
    countAgree("select count(x) from t where g = 99", 0L)
    samePaths("select min(s) from t where g = 99", input)._1 shouldBe List(Vector(Cell.Null))
    samePaths("select max(d) from t where g = 99", input)._1 shouldBe List(Vector(Cell.Null))
  }
