package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1667. A select with no FROM is one row and no user column, so a literal, a cast, and
 * an expression match DuckDB. The same form inside a CTE, a subquery, and a set operation does
 * too. `SELECT *` stays a named refusal: there is no input column to expand.
 */
final class TestSelectWithoutFrom1667 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val none: Map[String, Dataset[Row]] = Map.empty

  private val t: Map[String, Dataset[Row]] =
    Map("t" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array(1, 2)))))

  "select without FROM" should "project literals, casts, and expressions the way DuckDB does" in {
    val _ = duckPaths("select 1", none)
    val _ = duckPaths("select (1 + 2) * 3", none)
    val _ = duckPaths("select '2021-02-04'::date", none)
    val _ = duckPaths("select cast(1 as bigint)", none)
    val _ = duckPaths("select '2021-02-04 19:30:00'::timestamp", none)
    val _ = duckPaths("select 1 where 1 = 0", none)
    val _ = duckPaths("select 1 where 1 = 1", none)
    duckValue("select count(*)", none)
  }

  it should "keep a FROM-less select inside a CTE, a subquery, and a union" in {
    val _ = duckPaths("with s as (select 1 as n) select * from s", none)
    val _ = duckPaths("select * from (select 1 as n) s", none)
    val _ = duckPaths("select 1 union all select 2", none)
    val _ = duckPaths("select id from t where exists (select 1)", t)
  }

  it should "refuse a star with no FROM by name" in {
    refused("select *", "FROM", none)
  }
