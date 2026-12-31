package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1209: ORDER BY and LIMIT on a single aggregate without GROUP BY. The scalar path
 * (`Prepared.Value`) previously refused every tail; now an ORDER BY on the alias, ordinal 1 or the
 * same aggregate expression is accepted (a single row sorts trivially) and LIMIT/OFFSET/FETCH
 * apply to the one row, returning a one-column row result so an empty limit keeps the column.
 * Queries without a tail keep the `QueryResult.Value` path.
 */
final class TestSqlSingleAggregateTail1209 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.ints("v", Array(10, 20, 30, 40, 50, 60)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("id", Array.empty[Int]), WideInput.ints("v", Array.empty[Int])),
      1,
    ),
    "nulls" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableInts("v", Array(0, 0, 0), Array(false, false, false)),
      ),
      1,
    ),
    "big" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(131073)(identity)),
        WideInput.ints("v", Array.tabulate(131073)(id => id % 100)),
      ),
      1,
    ),
  )

  private def one(value: Cell): List[Vector[Cell]] = List(Vector(value))

  private def refused(sql: String, message: String): Unit =
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
    thrown.getMessage should include(message)

  "count(*) ordered by its alias" should "match DuckDB" in {
    agreePaths("select count(*) as n from t order by n limit 1", one(Cell.Int64(6)), tables)
  }

  "count(*) ordered by ordinal 1" should "match DuckDB" in {
    agreePaths("select count(*) as n from t order by 1 limit 1", one(Cell.Int64(6)), tables)
  }

  "count(*) ordered by the same aggregate" should "match DuckDB" in {
    agreePaths("select count(*) from t order by count(*) limit 1", one(Cell.Int64(6)), tables)
  }

  "sum ordered by its alias" should "match DuckDB" in {
    agreePaths("select sum(v) as s from t order by s limit 1", one(Cell.Int64(210)), tables)
  }

  "sum with limit 0" should "return an empty row result" in {
    agreePaths("select sum(v) from t limit 0", List.empty, tables)
  }

  "sum with an offset past the single row" should "return an empty row result" in {
    agreePaths("select sum(v) as s from t order by s limit 1 offset 1", List.empty, tables)
  }

  "min over an empty input ordered by its alias" should "return a null row" in {
    agreePaths("select min(v) as m from empty order by m limit 1", one(Cell.Null), tables)
  }

  "min over an empty input with limit 0" should "return an empty row result" in {
    agreePaths("select min(v) as m from empty limit 0", List.empty, tables)
  }

  "count of a column ordered by its alias" should "match DuckDB" in {
    agreePaths("select count(v) as n from t order by n limit 1", one(Cell.Int64(6)), tables)
  }

  "sum over an all-null input" should "return a null row" in {
    agreePaths("select sum(v) as s from nulls order by s limit 1", one(Cell.Null), tables)
  }

  "fetch first on a single aggregate" should "match DuckDB" in {
    agreePaths(
      "select count(*) as n from t fetch first 1 rows only",
      one(Cell.Int64(6)),
      tables,
    )
  }

  "a single aggregate tail inside a derived table" should "match DuckDB" in {
    agreePaths(
      "select * from (select count(*) as n from t order by n limit 0) s",
      List.empty,
      tables,
    )
  }

  "count(*) over more than 131072 rows with a tail" should "match DuckDB" in {
    agreePaths(
      "select count(*) as n from big order by n limit 1",
      one(Cell.Int64(131073)),
      tables,
    )
  }

  "a single aggregate without a tail" should "keep the scalar result" in {
    Sql.run("select count(*) from t", tables) match
      case QueryResult.Value(Some(value), _) => value shouldBe 6L
      case other => fail(s"expected a scalar, got $other")
  }

  "an invalid ordinal" should "be refused by name" in {
    refused("select count(*) as n from t order by 2 limit 1", "ORDER BY")
  }

  "an unknown sort column" should "be refused by name" in {
    refused("select count(*) as n from t order by nope limit 1", "ORDER BY")
  }

  "a sort by an input column" should "be refused by name" in {
    refused("select count(*) as n from t order by v limit 1", "ORDER BY")
  }

  "a negative limit" should "be refused by name" in {
    refused("select count(*) as n from t order by n limit -1", "limit must not be negative")
  }

  "nulls first" should "match DuckDB" in {
    agreePaths(
      "select count(*) as n from t order by n nulls first limit 1",
      one(Cell.Int64(6)),
      tables,
    )
  }
