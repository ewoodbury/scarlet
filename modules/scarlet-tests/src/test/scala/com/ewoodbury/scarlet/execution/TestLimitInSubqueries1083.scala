package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1083: `ORDER BY ... LIMIT` inside derived tables, `IN` subqueries and on one side of
 * a join, against the DuckDB oracle through [[SqlQueryCheck.agreePaths]]. Orders are fully
 * determined by distinct values, including a NULL value that sorts last; LIMIT 0, LIMIT larger
 * than the input, `OFFSET`, double nesting, and empty inputs are included. An `ORDER BY` inside an
 * `IN` / `NOT IN` subquery and a scalar subquery with `LIMIT` are refused by name; those pins
 * record DuckDB's expected rows.
 */
final class TestLimitInSubqueries1083 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableInts(
          "v",
          Array(50, 10, 40, 20, 60, 30, 70, 0),
          Array(true, true, true, true, true, true, true, false),
        ),
      ),
      2,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2, 3)), WideInput.ints("w", Array(100, 200, 300))),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.emptyIntArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private val smallest3: List[Vector[Cell]] = List(
    Vector(Cell.Int32(2), Cell.Int32(10)),
    Vector(Cell.Int32(4), Cell.Int32(20)),
    Vector(Cell.Int32(6), Cell.Int32(30)),
  )

  "a derived table with LIMIT" should "keep the smallest values" in {
    val _ = agreePaths(
      "select k, v from (select k, v from t order by v limit 3) q order by k",
      smallest3,
      tables,
    )
  }

  "a derived table with LIMIT 0" should "publish nothing" in {
    val _ = agreePaths(
      "select k, v from (select k, v from t order by v limit 0) q order by k",
      List.empty,
      tables,
    )
  }

  "a derived table with LIMIT larger than the input" should "keep every row" in {
    val _ = agreePaths(
      "select k, v from (select k, v from t order by v limit 99) q order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(50)),
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Int32(4), Cell.Int32(20)),
        Vector(Cell.Int32(5), Cell.Int32(60)),
        Vector(Cell.Int32(6), Cell.Int32(30)),
        Vector(Cell.Int32(7), Cell.Int32(70)),
        Vector(Cell.Int32(8), Cell.Null),
      ),
      tables,
    )
  }

  "a derived table with LIMIT on descending order" should "keep the largest values" in {
    val _ = agreePaths(
      "select k, v from (select k, v from t order by v desc limit 2) q order by k",
      List(Vector(Cell.Int32(5), Cell.Int32(60)), Vector(Cell.Int32(7), Cell.Int32(70))),
      tables,
    )
  }

  "a derived table with LIMIT past the NULL" should "keep the first present values" in {
    val _ = agreePaths(
      "select k, v from (select k, v from t order by v limit 4) q order by k",
      List(
        Vector(Cell.Int32(2), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Int32(4), Cell.Int32(20)),
        Vector(Cell.Int32(6), Cell.Int32(30)),
      ),
      tables,
    )
  }

  "a limited derived table joined to a base table" should "keep only the matched rows" in {
    val _ = agreePaths(
      "select q.k, q.v, u.w from (select k, v from t order by v limit 3) q join u on q.k = u.k order by q.k",
      List(Vector(Cell.Int32(2), Cell.Int32(10), Cell.Int32(200))),
      tables,
    )
  }

  "a limited derived table left-joined to a base table" should "null-extend the unmatched rows" in {
    val _ = agreePaths(
      "select q.k, q.v, u.w from (select k, v from t order by v limit 3) q left join u on q.k = u.k order by q.k",
      List(
        Vector(Cell.Int32(2), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(4), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(6), Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }

  "aggregates over a limited derived table" should "count and sum the kept rows" in {
    val _ = agreePaths(
      "select count(*), sum(v) from (select k, v from t order by v limit 3) q",
      List(Vector(Cell.Int64(3), Cell.Int64(60))),
      tables,
    )
  }

  "a CTE with LIMIT" should "keep the smallest values" in {
    val _ = agreePaths(
      "with q as (select k, v from t order by v limit 3) select k, v from q order by k",
      smallest3,
      tables,
    )
  }

  "an empty derived table with LIMIT" should "publish nothing" in {
    val _ = agreePaths(
      "select k, v from (select k, v from empty order by v limit 3) q order by k",
      List.empty,
      tables,
    )
  }

  "a derived table with LIMIT and OFFSET" should "skip the first rows" in {
    val _ = agreePaths(
      "select k, v from (select k, v from t order by v limit 2 offset 1) q order by k",
      List(Vector(Cell.Int32(4), Cell.Int32(20)), Vector(Cell.Int32(6), Cell.Int32(30))),
      tables,
    )
  }

  "a derived table grouped after LIMIT" should "count one row per key" in {
    val _ = agreePaths(
      "select k, count(*) from (select k, v from t order by v limit 5) q group by k order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1)),
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Int32(4), Cell.Int64(1)),
        Vector(Cell.Int32(6), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "a doubly nested limited derived table" should "limit twice" in {
    val _ = agreePaths(
      "select k, v from (select k, v from (select k, v from t order by v limit 5) q order by v desc limit 2) r order by k",
      List(Vector(Cell.Int32(1), Cell.Int32(50)), Vector(Cell.Int32(3), Cell.Int32(40))),
      tables,
    )
  }

  "an IN subquery with ORDER BY and LIMIT" should "be refused by name" in {
    // DuckDB: (2, 10), (4, 20).
    refused(
      "select k, v from t where k in (select k from t order by v limit 2) order by k",
      "ORDER BY is not supported",
      tables,
    )
  }

  "an IN subquery with descending ORDER BY and LIMIT" should "be refused by name" in {
    // DuckDB: (5, 60), (7, 70).
    refused(
      "select k, v from t where k in (select k from t order by v desc limit 2) order by k",
      "ORDER BY is not supported",
      tables,
    )
  }

  "an IN subquery with LIMIT 0" should "be refused by name" in {
    // DuckDB: no rows.
    refused(
      "select k, v from t where k in (select k from t order by v limit 0) order by k",
      "ORDER BY is not supported",
      tables,
    )
  }

  "an IN subquery with LIMIT larger than the input" should "be refused by name" in {
    // DuckDB: all 8 rows.
    refused(
      "select k, v from t where k in (select k from t order by v limit 99) order by k",
      "ORDER BY is not supported",
      tables,
    )
  }

  "an IN subquery over an empty table with ORDER BY and LIMIT" should "be refused by name" in {
    // DuckDB: no rows.
    refused(
      "select k, v from t where k in (select k from empty order by k limit 2) order by k",
      "ORDER BY is not supported",
      tables,
    )
  }

  "a NOT IN subquery with ORDER BY and LIMIT" should "be refused by name" in {
    // DuckDB: (1, 50), (3, 40), (5, 60), (6, 30), (7, 70), (8, Null).
    refused(
      "select k, v from t where k not in (select k from t order by v limit 2) order by k",
      "ORDER BY is not supported",
      tables,
    )
  }

  "a scalar subquery with LIMIT" should "be refused by name" in {
    // DuckDB: (10).
    refused(
      "select (select v from t order by v limit 1) as x",
      "that SQL syntax is not supported",
      tables,
    )
  }
