package com.ewoodbury.scarlet.execution

import java.util.concurrent.{Executors, TimeUnit}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1439: a comma join whose linking predicate is a column compared with an expression on
 * the other table. The expression is computed on that table and the join drops it. Null keys still
 * match nothing, and duplicate keys still multiply.
 */
final class TestCommaJoins1439 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val presentA: Array[Boolean] = Array(true, true, false, true)
  private val presentB: Array[Boolean] = Array(true, true, false, true)

  private val a: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.nullableInts("k", Array(10, 11, 0, 10), presentA),
    ),
    2,
  )

  private val b: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(7, 8, 9, 10)),
      WideInput.nullableInts("k", Array(11, 12, 0, 11), presentB),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("a" -> a, "b" -> b)

  "a comma join on a column and an expression" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid, b.id as bid from a, b where a.k = b.k - 1 order by aid, bid",
      tables,
    )
  }

  "the same link written with the expression first" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid, b.id as bid from a, b where b.k - 1 = a.k order by aid, bid",
      tables,
    )
  }

  "a one-sided filter beside that link" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid, b.id as bid from a, b where a.k = b.k - 1 and a.id > 1 " +
        "order by aid, bid",
      tables,
    )
  }

  "an equality that names both sides in the expression" should "stay refused" in {
    refused(
      "select a.id as aid from a, b where a.k = b.k + a.id",
      "JOIN is not supported",
      tables,
    )
  }

  "an equality of two expressions" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid, b.id as bid from a, b where a.k + 1 = b.k - 1 order by aid, bid",
      tables,
    )
  }

  "the same pair of expressions reversed" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid, b.id as bid from a, b where b.k - 1 = a.k + 1 order by aid, bid",
      tables,
    )
  }

  "two ungrouped aggregates" should "agree with DuckDB" in {
    duckPaths(
      "select x.n as xn, y.n as yn from (select count(*) n from a) x, " +
        "(select count(*) n from b) y",
      tables,
    )
  }

  "one ungrouped aggregate beside a table" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid, s.n as n from a, (select count(*) n from b) s order by aid",
      tables,
    )
  }

  "a grouped cte with no equi key" should "stay refused" in {
    refused(
      "with c as (select k, count(*) n from b group by k) select a.id from a, c",
      "JOIN is not supported",
      tables,
    )
  }

  "a grouped subquery with no equi link" should "stay refused" in {
    refused(
      "select a.id from a, (select k, count(*) n from b group by k) s",
      "JOIN is not supported",
      tables,
    )
  }

  "a one-sided between beside an equi link" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid, b.id as bid from a, b where a.k = b.k and " +
        "a.id between 1 and a.k - 8 order by aid, bid",
      tables,
    )
  }

  "an uncorrelated in of a comma join" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid from a where a.k in " +
        "(select b.k from b, a as c where b.k = c.k and c.id > 1) order by aid",
      tables,
    )
  }

  "exists over a comma join" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid from a where exists " +
        "(select * from b, a as c where a.k = b.k and b.k = c.k and c.id > 1) order by aid",
      tables,
    )
  }

  it should "agree from several threads on one prepared statement" in {
    val sql =
      "select a.id as aid from a where exists " +
        "(select * from b, a as c where a.k = b.k and b.k = c.k and c.id > 1) order by aid"
    val (expected, _) = duckPaths(sql, tables)
    val prepared = Sql.prepare(sql)
    val pool = Executors.newFixedThreadPool(4)
    try
      val futures = (0 until 4).map { _ =>
        val job: Runnable = () =>
          (0 until 8).foreach { _ =>
            val found = prepared.run(tables) match
              case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
              case QueryResult.Value(Some(_), _) => fail("expected rows")
              case QueryResult.Value(None, _) => fail("expected a scalar value")
            found shouldBe expected
          }
        pool.submit(job)
      }
      futures.foreach { future =>
        val _ = future.get(60L, TimeUnit.SECONDS)
      }
    finally pool.shutdownNow()
  }

  "a later expression after an expression key" should "agree with DuckDB" in {
    duckPaths(
      "select a.id as aid, (b.k - 1) / 2 as half from a, b " +
        "where a.k = b.k - 1 order by aid",
      tables,
    )
  }

  "an expression key beside a column named e0" should "agree with DuckDB" in {
    val extra = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(7, 8, 9, 10)),
        WideInput.nullableInts("k", Array(11, 12, 0, 11), presentB),
        WideInput.ints("e0", Array(1, 2, 3, 4)),
      ),
      2,
    )
    duckPaths(
      "select a.id as aid, b.id as bid from a, b where a.k = b.k - 1 order by aid, bid",
      Map("a" -> a, "b" -> extra),
    )
  }

  "a correlated in of a comma join" should "stay refused" in {
    refused(
      "select a.id from a where a.k in (select b.k from b, a as c where b.k = a.k)",
      "JOIN is not supported",
      tables,
    )
  }
