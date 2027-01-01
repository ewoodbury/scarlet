package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1102: `CROSS JOIN` and comma-separated `FROM` lists with `WHERE` filters that turn
 * them into equi or range joins, empty sides, single-row sides, and aggregates over the product.
 * Every form is compared with DuckDB.
 */
final class TestCrossJoinsFilters1102 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val a: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.ints("k", Array(1, 2, 3, 4)),
      WideInput.ints("v", Array(10, 20, 30, 40)),
    ),
    2,
  )

  private val b: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.ints("k", Array(2, 4, 1)),
      WideInput.ints("w", Array(100, 200, 300)),
    ),
    2,
  )

  private val c: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1)),
      WideInput.ints("k", Array(2)),
      WideInput.ints("w", Array(999)),
    ),
    1,
  )

  private val tables: Map[String, Dataset[Row]] = Map("a" -> a, "b" -> b, "c" -> c)

  private def scalarLong(sql: String, expected: Long): Unit =
    val saved = EngineConfig.get
    try
      List((true, true), (false, true), (true, false)).foreach { case (optimize, columnar) =>
        EngineConfig.set(saved.copy(optimize = optimize, columnarExecution = columnar))
        Sql.run(sql, tables) match
          case QueryResult.Value(Some(value: Number), _) => value.longValue() shouldBe expected
          case other => fail(s"expected a scalar value, got $other")
      }
    finally EngineConfig.set(saved)
    DuckConformance.query(sql, tables, Set.empty) shouldBe List(Vector(Cell.Int64(expected)))

  // ----- CROSS JOIN: refused by name in SqlFrom.step -----

  "a bare cross join" should "return the 12-row product" in {
    duckPaths("select a.id, b.id from a cross join b order by a.id, b.id", tables)
  }

  "a cross join with an equi filter" should "return (1,3), (2,1), (4,2)" in {
    duckPaths("select a.id, b.id from a cross join b where a.k = b.k order by a.id, b.id", tables)
  }

  "a cross join with a range filter" should "return (1,1), (1,2), (2,2)" in {
    duckPaths("select a.id, b.id from a cross join b where a.k < b.k order by a.id, b.id", tables)
  }

  "a cross join with a not-equal filter" should "return 9 rows" in {
    duckPaths("select a.id, b.id from a cross join b where a.k <> b.k order by a.id, b.id", tables)
  }

  "a cross join with a single-row side" should "return 4 rows" in {
    duckPaths("select a.id, c.id from a cross join c order by a.id, c.id", tables)
  }

  "a cross join with an empty right side" should "return no rows" in {
    duckPaths(
      "select a.id, b.id from a cross join b where b.w > 10000 order by a.id, b.id",
      tables,
    )
  }

  "a cross join count" should "return 12" in {
    duckValue("select count(*) from a cross join b", tables)
  }

  "a cross join group" should "return (1,3), (2,3), (3,3), (4,3)" in {
    duckPaths("select a.k, count(*) from a cross join b group by a.k order by a.k", tables)
  }

  // ----- comma form: only an equi predicate between the tables lowers -----

  "a bare comma-form count" should "return 12" in {
    // No equi predicate: SqlFrom.commaOpened takes no plain product.
    duckValue("select count(*) from a, b", tables)
  }

  "a comma-form equi count" should "count the three matching pairs" in {
    scalarLong("select count(*) from a, b where a.k = b.k", 3L)
  }

  "a comma-form equi with a left filter" should "count two pairs" in {
    scalarLong("select count(*) from a, b where a.k = b.k and a.v >= 20", 2L)
  }

  "a comma-form equi with a right filter" should "count two pairs" in {
    scalarLong("select count(*) from a, b where a.k = b.k and b.w <= 200", 2L)
  }

  "a comma-form range count" should "return 3" in {
    duckValue("select count(*) from a, b where a.k < b.k", tables)
  }

  "a comma-form not-equal count" should "return 9" in {
    duckValue("select count(*) from a, b where a.k <> b.k", tables)
  }

  "a comma-form both-sides count" should "return 6" in {
    duckValue("select count(*) from a, b where a.v >= 20 and b.w <= 200", tables)
  }

  "a comma-form or count" should "return 6" in {
    duckValue("select count(*) from a, b where a.k = 1 or b.k = 1", tables)
  }

  "a comma-form single-row count" should "return 4" in {
    duckValue("select count(*) from a, c", tables)
  }

  "a comma-form single-row equi count" should "be one" in {
    scalarLong("select count(*) from a, c where a.k = c.k", 1L)
  }

  "a comma-form empty right count" should "return 0" in {
    duckValue("select count(*) from a, b where b.w > 10000", tables)
  }

  "a comma-form empty left count" should "return 0" in {
    duckValue("select count(*) from a, b where a.v > 1000", tables)
  }

  "a comma-form distinct count" should "return 4" in {
    duckValue("select count(distinct a.k) from a, b", tables)
  }

  "a comma-form group" should "return (1,3), (2,3), (3,3), (4,3)" in {
    duckPaths("select a.k, count(*) from a, b group by a.k order by a.k", tables)
  }

  "a comma-form projection with aliases" should "match DuckDB" in {
    agreePaths(
      "select a.id as x, b.id as y from a, b where a.k = b.k order by x, y",
      List(
        Vector(Cell.Int32(1), Cell.Int32(3)),
        Vector(Cell.Int32(2), Cell.Int32(1)),
        Vector(Cell.Int32(4), Cell.Int32(2)),
      ),
      tables,
    )
  }
