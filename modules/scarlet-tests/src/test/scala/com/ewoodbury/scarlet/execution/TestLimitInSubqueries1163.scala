package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1163: `ORDER BY ... LIMIT`/`OFFSET` inside derived tables, `IN` subqueries and CTEs,
 * then joined, grouped or filtered outside. Every ordering is deterministic (tie-break on the
 * unique `id`). Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the
 * row path, and the DuckDB oracle).
 *
 * Fixture `t(id, v)`: (1,30),(2,10),(3,20),(4,10),(5,40),(6,20),(7,30),(8,50); `s(id, k)`:
 * (1,5),(2,7),(3,2); `n(id, v)`: (1,NULL),(2,10),(3,20).
 */
final class TestLimitInSubqueries1163 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.ints("v", Array(30, 10, 20, 10, 40, 20, 30, 50)),
      ),
      1,
    ),
    "s" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("id", Array(1, 2, 3)), WideInput.ints("k", Array(5, 7, 2))),
      1,
    ),
    "n" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.nullableInts("v", Array(0, 10, 20), Array(false, true, true)),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit = agreePaths(sql, rows, input)

  private def pairs(sql: String, values: List[(Int, Int)]): Unit =
    agree(sql, values.map((id, v) => Vector(Cell.Int32(id), Cell.Int32(v))))

  "a derived table with limit 3" should "keep the three smallest" in {
    pairs(
      "select * from (select id, v from t order by v, id limit 3) d order by id",
      List((2, 10), (3, 20), (4, 10)),
    )
  }

  "a derived table with limit and offset" should "skip then take" in {
    pairs(
      "select * from (select id, v from t order by v, id limit 3 offset 2) d order by id",
      List((1, 30), (3, 20), (6, 20)),
    )
  }

  "a derived table with descending limit 2" should "keep the two largest" in {
    pairs(
      "select * from (select id, v from t order by v desc, id limit 2) d order by id",
      List((5, 40), (8, 50)),
    )
  }

  "a derived table filtered outside" should "filter the limited rows" in {
    pairs(
      "select * from (select id, v from t order by v, id limit 4) d where v >= 20 order by id",
      List((3, 20), (6, 20)),
    )
  }

  "a CTE with limit 3" should "keep the three smallest" in {
    pairs(
      "with d as (select id, v from t order by v, id limit 3) select * from d order by id",
      List((2, 10), (3, 20), (4, 10)),
    )
  }

  "a CTE with limit joined outside" should "join the limited rows" in {
    agree(
      "with d as (select id, v from t order by v desc, id limit 4) select d.id, s.k from d join s on s.k = d.id order by d.id",
      List(Vector(Cell.Int32(5), Cell.Int32(5)), Vector(Cell.Int32(7), Cell.Int32(7))),
    )
  }

  "an IN subquery with limit 3" should "stay refused: DuckDB returns ids 2, 3, 4" in {
    refused(
      "select id from t where id in (select id from t order by v, id limit 3) order by id",
      "ORDER BY is not supported",
      input,
    )
  }

  "an IN subquery with limit and offset" should "stay refused: DuckDB returns ids 5, 7" in {
    refused(
      "select id from t where id in (select id from t order by v desc, id limit 2 offset 1) order by id",
      "ORDER BY is not supported",
      input,
    )
  }

  "a derived table grouped outside" should "count the limited rows" in {
    agree(
      "select v, count(*) from (select id, v from t order by v, id limit 6) d group by v order by v",
      List(
        Vector(Cell.Int32(10), Cell.Int64(2L)),
        Vector(Cell.Int32(20), Cell.Int64(2L)),
        Vector(Cell.Int32(30), Cell.Int64(2L)),
      ),
    )
  }

  "a derived table over an empty filter" should "return no rows" in {
    pairs(
      "select * from (select id, v from t where v > 1000 order by v, id limit 3) d order by id",
      List.empty,
    )
  }

  "a derived table with limit 0" should "return no rows" in {
    pairs("select * from (select id, v from t order by v, id limit 0) d order by id", List.empty)
  }

  "a derived table with a limit larger than the table" should "return every row" in {
    pairs(
      "select * from (select id, v from t order by v, id limit 100) d order by id",
      List((1, 30), (2, 10), (3, 20), (4, 10), (5, 40), (6, 20), (7, 30), (8, 50)),
    )
  }

  "a CTE with limit and offset filtered outside" should "filter the window" in {
    pairs(
      "with d as (select id, v from t order by v, id limit 5 offset 1) select * from d where v > 25 order by id",
      List((1, 30), (7, 30)),
    )
  }

  "an IN subquery over a derived table with limit" should "stay refused: DuckDB returns ids 5, 7, 8" in {
    refused(
      "select id from t where id in (select id from (select id, v from t order by v desc, id limit 3) d) order by id",
      "a parenthesized query is not supported",
      input,
    )
  }

  "a derived table with nulls and nulls last" should "put the null last" in {
    pairs(
      "select * from (select id, v from n order by v nulls last, id limit 2) d order by id",
      List((2, 10), (3, 20)),
    )
  }

  "a derived table re-ordered outside with limit" should "re-sort the full set" in {
    pairs(
      "select * from (select id, v from t order by v, id) d order by v desc, id limit 2",
      List((8, 50), (5, 40)),
    )
  }

  "a derived table with offset only" should "skip six rows" in {
    pairs(
      "select * from (select id, v from t order by v, id offset 6) d order by id",
      List((5, 40), (8, 50)),
    )
  }
