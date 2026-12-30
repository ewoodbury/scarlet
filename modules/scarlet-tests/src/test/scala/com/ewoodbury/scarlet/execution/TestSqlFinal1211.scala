package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1211: `FINAL` after the last relation of a comma list is a no-op, as DuckDB treats
 * it. `SqlClauses.plainSelect` accepts `isUsingFinal` only when every join is a comma join and the
 * last relation is a bare table or parenthesed select with no alias; `FINAL` after an alias, an
 * explicit join, or a WHERE clause keeps refusing by name. A FINAL on a comma list passes the
 * FINAL check but the comma join itself still refuses as `JOIN is not supported`; a parenthesed
 * FROM without an alias still refuses as `a parenthesized query is not supported`.
 */
final class TestSqlFinal1211 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.ints("v", Array(10, 20, 30, 40)),
    ),
    1,
  )
  private val l: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3)),
      WideInput.ints("k", Array(1, 2, 99)),
    ),
    1,
  )
  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2)),
      WideInput.ints("rv", Array(100, 200)),
    ),
    1,
  )
  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(200000)(i => i)),
      WideInput.ints("v", Array.tabulate(200000)(i => i % 7)),
    ),
    1,
  )
  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "l" -> l, "r" -> r, "big" -> big)

  "FINAL after a bare table" should "agree with DuckDB" in {
    agreePaths(
      "select id from t final order by id",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
      ),
      input,
    )
    agreePaths(
      "select id from t FINAL order by id",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
      ),
      input,
    )
    agreePaths(
      "select id from t final limit 2",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2))),
      input,
    )
    agreePaths(
      "select id, v from t final order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(30)),
        Vector(Cell.Int32(4), Cell.Int32(40)),
      ),
      input,
    )
    agreePaths(
      "select id from t final where id > 2 order by id",
      List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
      input,
    )
    agreePaths(
      "select id, count(*) from t final group by id order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
      ),
      input,
    )
    agreePaths(
      "select id from (select id from t final order by id) as sub order by id",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
        Vector(Cell.Int32(4)),
      ),
      input,
    )
    agreePaths(
      "select id from big final order by id limit 3",
      List(Vector(Cell.Int32(0)), Vector(Cell.Int32(1)), Vector(Cell.Int32(2))),
      input,
    )
  }

  it should "keep refusing FINAL after an alias, an explicit join, or a WHERE clause" in {
    refused(
      "select id from t as x final where id > 1 order by id",
      "FINAL is not supported",
      input,
    )
    refused("select id from t x final order by id", "FINAL is not supported", input)
    refused(
      "select l.id, r.rv from l join r on l.k = r.k final order by 1",
      "FINAL is not supported",
      input,
    )
    refused(
      "select id from (select id from t order by id) as sub final order by id",
      "FINAL is not supported",
      input,
    )
    refused("select id from t where id = 1 final", "FINAL", input)
  }

  it should "pass the FINAL check on shapes that refuse for other reasons" in {
    refusedAtCollect(
      "select id from (select id from t order by id) final order by id",
      "a parenthesized query is not supported",
      input,
    )
    refused("select id from t, r final order by 1", "JOIN is not supported", input)
  }
