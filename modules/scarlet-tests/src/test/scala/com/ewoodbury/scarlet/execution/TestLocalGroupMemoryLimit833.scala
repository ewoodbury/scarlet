package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 833: `LocalGroup.partials` estimates `WideGroupSpill.retainedBytes(rows,
 * fields.size)` and reserves it against the query's `MemoryAccount` before any worker folds its
 * run, so a `memoryLimitBytes` limit fails with [[MemoryLimitExceededException]] instead of
 * growing without bound. The keys here repeat 20 times each, far past the local-fold shrink
 * threshold, so the fold runs through `LocalGroup`. A 1-byte limit refuses the query, a generous
 * limit and no limit keep the same groups, and an empty input estimates zero and succeeds under
 * any limit.
 */
class TestLocalGroupMemoryLimit833 extends AnyFlatSpec with Matchers:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> columns(
      WideInput.ints("k", Array.tabulate(60)(at => at % 3 + 1)),
      WideInput.ints("v", Array.tabulate(60)(at => at + 1)),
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

  private val sql = "select k, count(*) as n, sum(v) as s from t group by k order by k"

  "a local group under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect(sql, tiny)
    }
  }

  it should "keep its groups with no limit and with a generous limit" in {
    val expected = List(
      Vector(Cell.Int32(1), Cell.Int64(20L), Cell.Int64(590L)),
      Vector(Cell.Int32(2), Cell.Int64(20L), Cell.Int64(610L)),
      Vector(Cell.Int32(3), Cell.Int64(20L), Cell.Int64(630L)),
    )
    collect(sql) shouldBe expected
    collect(sql, generous) shouldBe expected
  }

  "a local group over empty input under a tiny memory limit" should "succeed, estimating zero" in {
    collect(
      "select k, count(*) as n, sum(v) as s from empty group by k order by k",
      tiny,
    ) shouldBe List.empty[Vector[Cell]]
  }
