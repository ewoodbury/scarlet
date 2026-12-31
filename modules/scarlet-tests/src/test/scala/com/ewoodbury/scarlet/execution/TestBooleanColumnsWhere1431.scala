package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1431: boolean columns in `WHERE` — a bare `flag`, `flag` beside another condition,
 * `flag = true` / `= false` / `<> true` / `<> false`, and `not flag`. Every query is checked
 * against DuckDB on the optimize-on, optimize-off and row paths, and a NULL flag is unknown, not
 * false, in every form.
 */
final class TestBooleanColumnsWhere1431 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  private def ids(values: Int*): List[Vector[Cell]] =
    values.toList.map(id => Vector(Cell.Int32(id)))

  "a bare boolean column" should "keep only true rows" in {
    duckPaths("select id from t where flag order by id", input)
    agreePaths("select id from t where flag order by id", ids(1, 3), input)
  }

  it should "combine with another condition" in {
    duckPaths("select id from t where v > 15 and flag order by id", input)
    agreePaths("select id from t where v > 15 and flag order by id", ids(3), input)
    duckPaths("select id from t where flag or v = 20 order by id", input)
    agreePaths("select id from t where flag or v = 20 order by id", ids(1, 2, 3), input)
  }

  "a boolean column compared with a literal" should "match DuckDB" in {
    duckPaths("select id from t where flag = true order by id", input)
    agreePaths("select id from t where flag = true order by id", ids(1, 3), input)
    duckPaths("select id from t where flag = false order by id", input)
    agreePaths("select id from t where flag = false order by id", ids(2, 4, 6), input)
    duckPaths("select id from t where flag <> true order by id", input)
    agreePaths("select id from t where flag <> true order by id", ids(2, 4, 6), input)
    duckPaths("select id from t where flag <> false order by id", input)
    agreePaths("select id from t where flag <> false order by id", ids(1, 3), input)
    duckPaths("select id from t where true = flag order by id", input)
    agreePaths("select id from t where true = flag order by id", ids(1, 3), input)
    duckPaths("select id from t where false = flag order by id", input)
    agreePaths("select id from t where false = flag order by id", ids(2, 4, 6), input)
  }

  "`not flag`" should "keep only false rows" in {
    duckPaths("select id from t where not flag order by id", input)
    agreePaths("select id from t where not flag order by id", ids(2, 4, 6), input)
    duckPaths("select id from t where not (flag) order by id", input)
    agreePaths("select id from t where not (flag) order by id", ids(2, 4, 6), input)
  }

  "a boolean column in a selected expression" should "agree" in {
    duckPaths("select id, flag from t where flag order by id", input)
    agreePaths(
      "select id, flag from t where flag order by id",
      List(Vector(Cell.Int32(1), Cell.Bool(true)), Vector(Cell.Int32(3), Cell.Bool(true))),
      input,
    )
  }
