package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1150: scalar subqueries returning zero or several rows. Zero rows give `NULL`, one
 * row gives its value, and several rows refuse by name. Every agreeing query runs through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 *
 * Fixture: outer `o(id, k)`: (1,1),(2,2),(3,3),(4,NULL),(5,1); inner `d(k, x)`: (1,10),
 * (1,20),(2,30); single-column inner `s(k, x)`: (1,10),(2,30); uncorrelated `v(x)`: (5),(7).
 */
final class TestScalarSubqueryManyRows1150 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "o" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5)),
        WideInput.nullableInts("k", Array(1, 2, 3, 0, 1), Array(true, true, true, false, true)),
      ),
      1,
    ),
    "d" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2)),
        WideInput.ints("x", Array(10, 20, 30)),
      ),
      1,
    ),
    "s" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2)),
        WideInput.ints("x", Array(10, 30)),
      ),
      1,
    ),
    "v" -> DatasetPlans.ofColumns(Vector(WideInput.ints("x", Array(5, 7))), 1),
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2)),
        WideInput.strings("name", Array("a", "b")),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit = agreePaths(sql, rows, input)

  "a correlated scalar subquery with zero rows" should "give null" in {
    agree(
      "select id, (select x from d where d.k = o.k and x < 15) from o order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(10)),
      ),
    )
  }

  "a correlated scalar subquery with one row" should "give its value" in {
    agree(
      "select id, (select x from s where s.k = o.k) from o order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(30)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Int32(10)),
      ),
    )
  }

  "an uncorrelated scalar subquery with zero rows" should "give null" in {
    agree(
      "select id, (select x from v where x > 100) from o order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
  }

  "an uncorrelated scalar subquery with one row" should "give its value" in {
    agree(
      "select id, (select x from v where x = 7) from o order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(7)),
        Vector(Cell.Int32(2), Cell.Int32(7)),
        Vector(Cell.Int32(3), Cell.Int32(7)),
        Vector(Cell.Int32(4), Cell.Int32(7)),
        Vector(Cell.Int32(5), Cell.Int32(7)),
      ),
    )
  }

  "a scalar subquery in WHERE with one row" should "compare its value" in {
    agree(
      "select id from o where (select x from s where s.k = o.k) > 15 order by id",
      List(Vector(Cell.Int32(2))),
    )
  }

  "a correlated scalar subquery over strings" should "give the matching name" in {
    agree(
      "select id, (select name from t where t.k = o.k) from o order by id",
      List(
        Vector(Cell.Int32(1), Cell.Utf8("a")),
        Vector(Cell.Int32(2), Cell.Utf8("b")),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Utf8("a")),
      ),
    )
  }

  "a zero-row scalar subquery in WHERE" should "match no rows" in {
    agree(
      "select id from o where (select x from d where d.k = o.k and x < 15) > 100 order by id",
      List.empty,
    )
  }

  "a zero-row scalar subquery with IS NULL" should "match the unmatched keys" in {
    agree(
      "select id from o where (select name from t where t.k = o.k) is null order by id",
      List(Vector(Cell.Int32(3)), Vector(Cell.Int32(4))),
    )
  }

  "a filtered scalar subquery with no surviving rows" should "give null everywhere" in {
    agree(
      "select id, (select x from s where s.k = o.k and s.x > 100) from o order by id",
      List(
        Vector(Cell.Int32(1), Cell.Null),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Null),
        Vector(Cell.Int32(5), Cell.Null),
      ),
    )
  }

  "a scalar subquery with LIMIT 1" should "stay refused: DuckDB returns (1,20),(2,30),(3,null),(4,null),(5,20)" in {
    refused(
      "select id, (select x from d where d.k = o.k order by x desc limit 1) from o order by id",
      "LIMIT in this subquery is not supported",
      input,
    )
  }

  "a correlated scalar subquery with several rows" should "stay refused by name" in {
    refused(
      "select id, (select x from d where d.k = o.k) from o order by id",
      "a correlated scalar returned more than one row",
      input,
    )
  }

  "an uncorrelated scalar subquery with several rows" should "stay refused by name" in {
    refused(
      "select id, (select x from v) from o order by id",
      "a scalar subquery returned more than one row",
      input,
    )
  }
