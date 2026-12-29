package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestSelectWithoutFrom899 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "select without from" should "evaluate literals and expressions on one row" in {
    val _ = duckPaths("select 1 + 1", nums)
    val _ = duckPaths("select 2.5", nums)
    val _ = duckPaths("select 1 where true", nums)
    val _ = duckPaths("select 1 where false", nums)
    val _ = duckPaths("select 1 order by 1 desc", nums)
    val _ = duckPaths("select 1 limit 0", nums)
    val _ = duckPaths("select 1 limit 5", nums)
  }

  "select without from" should "keep typed nulls" in {
    val _ = duckPaths("select cast(null as varchar), cast(null as bigint), cast(null as decimal(10, 2))", nums)
  }

  "select without from" should "count its single row" in {
    Sql.run("select count(*)", nums) match
      case QueryResult.Value(Some(1L), _) => succeed
      case other => fail(s"count(*) gave $other")
    Sql.run("select count(*) where false", nums) match
      case QueryResult.Value(Some(0L), _) => succeed
      case other => fail(s"count(*) where false gave $other")
  }

  "select without from" should "combine arms under set operations" in {
    val _ = duckPaths("select 1 union all select 2", nums)
    val _ = duckPaths("select 1 union select 1", nums)
  }

  "select without from" should "refuse a bare star, as DuckDB does" in {
    refused("select *", "that SQL syntax is not supported", nums)
  }
