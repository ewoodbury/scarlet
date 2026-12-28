package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 748: columnar DISTINCT (first-seen `WideUnique` path) and window ranking reserve
 * their working set against the query's memory account, so a `memoryLimitBytes` limit fails with
 * [[MemoryLimitExceededException]] instead of growing without bound. The grouped distinct path
 * reserves through `ColumnSpill.group` and set operations through `ColumnSetOp.run`; neither is
 * reserved twice.
 */
class TestDistinctWindowMemoryLimit748 extends AnyFlatSpec with Matchers:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> columns(
      WideInput.ints("k", Array(2, 1, 2, 1, 3, 3, 2)),
      WideInput.ints("v", Array(10, 20, 30, 40, 50, 60, 70)),
    ),
  )

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))

  private def collect(sql: String, options: QueryOptions = QueryOptions()): List[Vector[Cell]] =
    Sql.run(sql, tables, Seq.empty, options) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  "a DISTINCT query under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect("select distinct k from t order by k", tiny)
    }
  }

  it should "match the oracle with no limit and with a generous limit" in {
    val expected = List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    collect("select distinct k from t order by k") shouldBe expected
    collect(
      "select distinct k from t order by k",
      QueryOptions(memoryLimitBytes = Some(1L << 40)),
    ) shouldBe expected
  }

  "a window ranking query under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect(
        "select k, v, rank() over (partition by k order by v) as r from t order by k, v",
        tiny,
      )
    }
  }

  it should "match the oracle with no limit and with a generous limit" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(20), Cell.Int64(1L)),
      Vector(Cell.Int32(1), Cell.Int32(40), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int32(10), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int32(30), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int32(70), Cell.Int64(3L)),
      Vector(Cell.Int32(3), Cell.Int32(50), Cell.Int64(1L)),
      Vector(Cell.Int32(3), Cell.Int32(60), Cell.Int64(2L)),
    )
    collect(
      "select k, v, rank() over (partition by k order by v) as r from t order by k, v",
    ) shouldBe expected
    collect(
      "select k, v, rank() over (partition by k order by v) as r from t order by k, v",
      QueryOptions(memoryLimitBytes = Some(1L << 40)),
    ) shouldBe expected
  }

  "an INTERSECT query under a tiny memory limit" should "fail, and succeed unlimited" in {
    intercept[MemoryLimitExceededException] {
      collect("select k from t intersect select k from t order by k", tiny)
    }
    collect("select k from t intersect select k from t order by k") shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
  }
