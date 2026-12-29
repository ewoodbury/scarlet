package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1101: self joins with aliases. Aggregated self joins agree with DuckDB, including
 * duplicate keys, null keys, and LEFT joins. Plain projections over a self join fail on duplicate
 * output column names (both sides carry `id`, `k`, `v`), and non-equi, inequality and CROSS joins
 * are refused; DuckDB's expected rows are recorded in the assignment Results.
 */
final class TestSelfJoinsAliases1101 extends AnyFlatSpec with SqlQueryCheck:

  // id, k (nullable), v
  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5)),
      WideInput.nullableInts("k", Array(1, 1, 2, 0, 3), Array(true, true, true, false, true)),
      WideInput.ints("v", Array(10, 20, 30, 40, 50)),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t)

  "aggregated self joins" should "agree with DuckDB" in {
    agreePaths(
      "select a.k, count(*) from t a join t b on a.k = b.k group by a.k order by a.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
      ),
      input,
    )
    agreePaths(
      "select a.id, sum(b.v) from t a join t b on a.k = b.k group by a.id order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(30)),
        Vector(Cell.Int32(2), Cell.Int64(30)),
        Vector(Cell.Int32(3), Cell.Int64(30)),
        Vector(Cell.Int32(5), Cell.Int64(50)),
      ),
      input,
    )
    agreePaths(
      "select a.id, count(b.id) from t a left join t b on a.k = b.k group by a.id order by a.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int64(2)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(0)),
        Vector(Cell.Int32(5), Cell.Int64(1)),
      ),
      input,
    )
  }

  it should "refuse plain projections over a self join" in {
    refusedAtCollect(
      "select a.id, b.id from t a join t b on a.k = b.k order by a.id, b.id",
      "column names must be unique",
      input,
    )
    refusedAtCollect(
      "select a.id, b.id from t a left join t b on a.k = b.k order by a.id, b.id",
      "column names must be unique",
      input,
    )
    refusedAtCollect(
      "select a.id, b.id from t a join t b on a.id = b.id order by a.id",
      "column names must be unique",
      input,
    )
    refusedAtCollect(
      "select a.id, b.id, c.id from t a join t b on a.k = b.k join t c on b.k = c.k order by a.id, b.id, c.id limit 8",
      "column names must be unique",
      input,
    )
  }

  it should "refuse non-equi, inequality and CROSS joins" in {
    refused(
      "select a.id, b.id from t a join t b on a.k = b.k and a.id < b.id order by a.id, b.id",
      "JOIN is not supported",
      input,
    )
    refused(
      "select a.id, b.id from t a join t b on a.v < b.v order by a.id, b.id limit 5",
      "JOIN is not supported",
      input,
    )
    refused(
      "select a.id, b.id from t a cross join t b order by a.id, b.id limit 5",
      "JOIN is not supported",
      input,
    )
  }
