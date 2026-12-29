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
 * `CROSS JOIN` itself is refused by name in lead-owned `SqlFrom`; those shapes are pinned with
 * [[SqlQueryCheck.refused]] and DuckDB's answers recorded. The comma form only lowers when a
 * `WHERE` equi predicate ties the two tables together (`SqlFrom.commaOpened`); those counts are
 * compared with DuckDB through a local `scalarLong` over the same three paths plus the DuckDB
 * oracle, and non-equi comma forms are pinned the same way.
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

  "a bare cross join" should "stay refused by name: DuckDB returns the 12-row product" in {
    refused(
      "select a.id, b.id from a cross join b order by a.id, b.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a cross join with an equi filter" should "stay refused by name: DuckDB returns (1,3), (2,1), (4,2)" in {
    refused(
      "select a.id, b.id from a cross join b where a.k = b.k order by a.id, b.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a cross join with a range filter" should "stay refused by name: DuckDB returns (1,1), (1,2), (2,2)" in {
    refused(
      "select a.id, b.id from a cross join b where a.k < b.k order by a.id, b.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a cross join with a not-equal filter" should "stay refused by name: DuckDB returns 9 rows" in {
    refused(
      "select a.id, b.id from a cross join b where a.k <> b.k order by a.id, b.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a cross join with a single-row side" should "stay refused by name: DuckDB returns 4 rows" in {
    refused(
      "select a.id, c.id from a cross join c order by a.id, c.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a cross join with an empty right side" should "stay refused by name: DuckDB returns no rows" in {
    refused(
      "select a.id, b.id from a cross join b where b.w > 10000 order by a.id, b.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a cross join count" should "stay refused by name: DuckDB returns 12" in {
    refused("select count(*) from a cross join b", "JOIN is not supported", tables)
  }

  "a cross join group" should "stay refused by name: DuckDB returns (1,3), (2,3), (3,3), (4,3)" in {
    refused(
      "select a.k, count(*) from a cross join b group by a.k order by a.k",
      "JOIN is not supported",
      tables,
    )
  }

  // ----- comma form: only an equi predicate between the tables lowers -----

  "a bare comma-form count" should "stay refused by name: DuckDB returns 12" in {
    // No equi predicate: SqlFrom.commaOpened takes no plain product.
    refused("select count(*) from a, b", "JOIN is not supported", tables)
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

  "a comma-form range count" should "stay refused by name: DuckDB returns 3" in {
    refused("select count(*) from a, b where a.k < b.k", "JOIN is not supported", tables)
  }

  "a comma-form not-equal count" should "stay refused by name: DuckDB returns 9" in {
    refused("select count(*) from a, b where a.k <> b.k", "JOIN is not supported", tables)
  }

  "a comma-form both-sides count" should "stay refused by name: DuckDB returns 6" in {
    refused("select count(*) from a, b where a.v >= 20 and b.w <= 200", "JOIN is not supported", tables)
  }

  "a comma-form or count" should "stay refused by name: DuckDB returns 6" in {
    refused("select count(*) from a, b where a.k = 1 or b.k = 1", "JOIN is not supported", tables)
  }

  "a comma-form single-row count" should "stay refused by name: DuckDB returns 4" in {
    refused("select count(*) from a, c", "JOIN is not supported", tables)
  }

  "a comma-form single-row equi count" should "be one" in {
    scalarLong("select count(*) from a, c where a.k = c.k", 1L)
  }

  "a comma-form empty right count" should "stay refused by name: DuckDB returns 0" in {
    refused("select count(*) from a, b where b.w > 10000", "JOIN is not supported", tables)
  }

  "a comma-form empty left count" should "stay refused by name: DuckDB returns 0" in {
    refused("select count(*) from a, b where a.v > 1000", "JOIN is not supported", tables)
  }

  "a comma-form distinct count" should "stay refused by name: DuckDB returns 4" in {
    refused("select count(distinct a.k) from a, b", "JOIN is not supported", tables)
  }

  "a comma-form group" should "stay refused by name: DuckDB returns (1,3), (2,3), (3,3), (4,3)" in {
    refused(
      "select a.k, count(*) from a, b group by a.k order by a.k",
      "JOIN is not supported",
      tables,
    )
  }

  "a comma-form projection with aliases" should "stay refused at collect: project ordinals must be unique" in {
    // DuckDB returns (1,3), (2,1), (4,2). WidePack.checked refuses the duplicated ordinals
    // through PhysicalPlanner.fallback.
    refusedAtCollect(
      "select a.id as x, b.id as y from a, b where a.k = b.k order by x, y",
      "project ordinals must be unique",
      tables,
    )
  }
