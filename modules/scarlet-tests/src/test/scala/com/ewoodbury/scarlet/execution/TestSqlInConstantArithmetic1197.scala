package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.Sql

/**
 * Assignment 1197: constant arithmetic in an `IN` list over decimal and date columns. Integer and
 * bigint lists were covered by `TestInConstantArithmetic1004`; here a decimal list member folded
 * from `1.0 + 1.0` rescales to the column's `Decimal(9, 2)`, and a numeric constant in a date list
 * is refused by name, matching DuckDB, which errors on INTEGER to DATE casts in an `IN` list. One
 * case runs over more than 131,072 rows.
 */
final class TestSqlInConstantArithmetic1197 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "d" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.decimals("dec", 9, 2, Array(200L, 600L, 250L, 0L, -200L, 1234L)),
        WideInput.dates("d", Array(19737, 19738, 19739, 19740, 19741, 19742)),
      ),
      1,
    ),
    "big" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(131073)(identity)),
        WideInput.ints("k", Array.tabulate(131073)(id => id % 7)),
      ),
      1,
    ),
  )

  private def ids(values: Int*): List[Vector[Cell]] =
    values.map(id => Vector(Cell.Int32(id))).toList

  private def refused(sql: String, message: String): Unit =
    val thrown = the[IllegalArgumentException] thrownBy Sql.run(sql, tables)
    thrown.getMessage should include(message)

  "decimal arithmetic in an IN list" should "match DuckDB" in {
    agreePaths(
      "select id from d where dec in (1.0 + 1.0, 2.0 * 3.0) order by id",
      ids(1, 2),
      tables,
    )
  }

  "integer arithmetic in a decimal IN list" should "match DuckDB" in {
    agreePaths("select id from d where dec in (1 + 1, 2 * 3) order by id", ids(1, 2), tables)
  }

  "decimal arithmetic in a NOT IN list" should "match DuckDB" in {
    agreePaths(
      "select id from d where dec not in (1.0 + 1.0, 2.0 * 3.0) order by id",
      ids(3, 4, 5, 6),
      tables,
    )
  }

  "negative and fractional decimal arithmetic" should "match DuckDB" in {
    agreePaths(
      "select id from d where dec in (0.5 + 1.5, -1.0 - 1.0) order by id",
      ids(1, 5),
      tables,
    )
  }

  "a decimal IN list with a NULL member" should "match DuckDB" in {
    agreePaths("select id from d where dec in (1.0 + 1.0, null) order by id", ids(1), tables)
  }

  "integer arithmetic over a date column" should "be refused by name" in {
    refused(
      "select id from d where d in (19737 + 0, 19738 + 1) order by id",
      "a number is not a date",
    )
  }

  "a plain integer in a date IN list" should "be refused by name" in {
    refused("select id from d where d in (19737, 19738) order by id", "a number is not a date")
  }

  "constant arithmetic in an IN list" should "group over more than 131072 rows" in {
    agreePaths(
      "select k, count(*) as n from big where k in (1 + 1, 2 * 3) group by k order by k",
      List(
        Vector(Cell.Int32(2), Cell.Int64(18725L)),
        Vector(Cell.Int32(6), Cell.Int64(18724L)),
      ),
      tables,
    )
  }
