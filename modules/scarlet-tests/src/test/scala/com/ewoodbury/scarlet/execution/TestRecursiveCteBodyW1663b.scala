package com.ewoodbury.scarlet.execution

import scala.util.{Failure, Success, Try}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.Sql

/**
 * Assignment W1663b: `WITH RECURSIVE` bodies that are not set operations must not throw a raw
 * ClassCastException. From `cte/incorrect_recursive_cte.test` record 1 and `cte/test_cte.test`
 * records 24 and 25; each case is checked against DuckDB or must refuse with a named Scarlet
 * failure.
 */
final class TestRecursiveCteBodyW1663b extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val ids: Map[String, Dataset[Row]] = Map(
    "ids" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("id", Array(1, 2, 3))),
      1,
    ),
  )

  private def duckOrNamedRefusal(
      sql: String,
      expected: List[Vector[Cell]],
      input: Map[String, Dataset[Row]],
  ): Unit =
    Try(duckPaths(sql, input)._1) match
      case Success(rows) => rows shouldBe expected
      case Failure(error: IllegalArgumentException) =>
        error.isInstanceOf[ScarletException] shouldBe true
        Option(error.getMessage).exists(_.nonEmpty) shouldBe true
      case Failure(error) => fail(s"expected DuckDB agreement or a named refusal, got $error")

  "a WITH RECURSIVE body without a self reference" should "run as an ordinary CTE" in {
    val (rows, _) = duckPaths(
      "with recursive cte as (select id from ids where id = 2) select id from cte",
      ids,
    )
    rows shouldBe List(Vector(Cell.Int32(2)))
  }

  it should "run a doubly parenthesized plain body that names real tables" in {
    val (rows, _) = duckPaths(
      """with recursive t as (
        |  (((select id from ids where id = 2)))
        |) select id from t order by id""".stripMargin,
      ids,
    )
    rows shouldBe List(Vector(Cell.Int32(2)))
  }

  it should "run a recursive body with parenthesized arms" in {
    val (rows, _) = duckPaths(
      """with recursive t as (
        |  (select id from ids where id = 1)
        |  union all
        |  (select id + 1 from t where id < 4)
        |) select id from t order by id""".stripMargin,
      ids,
    )
    rows shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
  }

  it should "not crash on a scalar body from the DuckDB record" in {
    duckOrNamedRefusal(
      "WITH RECURSIVE cte AS (SELECT 42) SELECT * FROM cte;",
      List(Vector(Cell.Int32(42))),
      Map.empty,
    )
  }

  it should "not crash on parenthesized non-recursive bodies from the DuckDB record" in {
    duckOrNamedRefusal(
      """WITH RECURSIVE
        |  t(b) AS MATERIALIZED (
        |    (WITH helper(c) AS (
        |      SELECT 5
        |    ), h1 AS
        |    (SELECT * FROM helper h
        |    UNION
        |    SELECT 7 FROM helper h)
        |    SELECT * FROM h1)
        |  )
        |SELECT * FROM t ORDER BY b;""".stripMargin,
      List(Vector(Cell.Int32(5)), Vector(Cell.Int32(7))),
      Map.empty,
    )
    duckOrNamedRefusal(
      """WITH RECURSIVE
        |  t(b) AS MATERIALIZED (
        |    (WITH helper(c) AS (
        |      SELECT 5
        |    )
        |    SELECT * FROM helper h
        |    UNION
        |    SELECT 7
        |    )
        |  )
        |SELECT * FROM t ORDER BY b;""".stripMargin,
      List(Vector(Cell.Int32(5)), Vector(Cell.Int32(7))),
      Map.empty,
    )
  }

  "a self-recursive body that is not a union all" should "refuse by name, not by cast" in {
    val error = the[IllegalArgumentException] thrownBy Sql.run(
      "WITH RECURSIVE t AS (SELECT * FROM t) SELECT * FROM t",
      Map.empty,
    )
    error.getMessage should include("recursive with must be union all")
  }
