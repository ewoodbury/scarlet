package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 831: `ColumnWindow.rank` estimates twice `WideOrderSpill.retainedBytes(total,
 * outWidth)` — bucket copies, ranked outputs, and the final sort are live together — and reserves
 * it against the query's `MemoryAccount` before any of them is built, so a `memoryLimitBytes`
 * limit fails with [[MemoryLimitExceededException]] instead of growing without bound. A 1-byte
 * limit refuses a non-empty window, a generous limit and no limit keep today's rows, and an empty
 * input estimates zero and succeeds under any limit.
 */
class TestColumnWindowMemoryLimit831 extends AnyFlatSpec with Matchers:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> columns(
      WideInput.ints("k", Array(2, 1, 2, 1, 3, 3, 2)),
      WideInput.ints("v", Array(10, 20, 30, 40, 50, 60, 70)),
    ),
    "empty" -> columns(
      WideInput.ints("k", Array.emptyIntArray),
      WideInput.ints("v", Array.emptyIntArray),
    ),
  )

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private def collect(sql: String, options: QueryOptions = QueryOptions()): List[Vector[Cell]] =
    Sql.run(sql, tables, Seq.empty, options) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  "a row_number window under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect(
        "select k, v, row_number() over (partition by k order by v) as r from t order by k, v",
        tiny,
      )
    }
  }

  it should "keep its rows with no limit and with a generous limit" in {
    val sql =
      "select k, v, row_number() over (partition by k order by v) as r from t order by k, v"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int32(20), Cell.Int64(1L)),
      Vector(Cell.Int32(1), Cell.Int32(40), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int32(10), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int32(30), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int32(70), Cell.Int64(3L)),
      Vector(Cell.Int32(3), Cell.Int32(50), Cell.Int64(1L)),
      Vector(Cell.Int32(3), Cell.Int32(60), Cell.Int64(2L)),
    )
    collect(sql) shouldBe expected
    collect(sql, generous) shouldBe expected
  }

  "a sum window under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect("select k, sum(v) over (partition by k) as s from t order by k, v", tiny)
    }
  }

  it should "keep its rows with no limit and with a generous limit" in {
    val sql = "select k, sum(v) over (partition by k) as s from t order by k, v"
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(60L)),
      Vector(Cell.Int32(1), Cell.Int64(60L)),
      Vector(Cell.Int32(2), Cell.Int64(110L)),
      Vector(Cell.Int32(2), Cell.Int64(110L)),
      Vector(Cell.Int32(2), Cell.Int64(110L)),
      Vector(Cell.Int32(3), Cell.Int64(110L)),
      Vector(Cell.Int32(3), Cell.Int64(110L)),
    )
    collect(sql) shouldBe expected
    collect(sql, generous) shouldBe expected
  }

  "an empty window under a tiny memory limit" should "succeed, estimating zero" in {
    collect(
      "select k, v, row_number() over (partition by k order by v) as r from empty order by k, v",
      tiny,
    ) shouldBe List.empty[Vector[Cell]]
  }
