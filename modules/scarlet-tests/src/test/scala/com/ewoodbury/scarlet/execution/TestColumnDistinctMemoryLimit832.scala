package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 832: both `ColumnDistinct` paths reserve their working set against the query's memory
 * account. The first-seen path reserves in `ColumnDistinct.run` (assignment 748) and the grouped
 * path through `ColumnSpill.group`; this suite pins the grouped path (>1024 dense rows) and the
 * empty-input case, which the 748 suite does not reach.
 */
class TestColumnDistinctMemoryLimit832 extends AnyFlatSpec with Matchers:

  private val big: Map[String, Dataset[Row]] = Map(
    "t" -> columns(WideInput.ints("k", Array.tabulate(2000)(i => i % 7))),
  )
  private val small: Map[String, Dataset[Row]] = Map(
    "t" -> columns(WideInput.ints("k", Array(2, 1, 2, 1, 3))),
  )

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))

  private def collect(
      sql: String,
      tables: Map[String, Dataset[Row]] = big,
      options: QueryOptions = QueryOptions(),
  ): List[Vector[Cell]] =
    Sql.run(sql, tables, Seq.empty, options) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  "the grouped distinct path under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect("select distinct k from t order by k", options = tiny)
    }
  }

  it should "match the oracle with no limit and with a generous limit" in {
    // The grouped path emits one row per distinct key with its count.
    val expected =
      (0 until 7).toList.map(i => Vector(Cell.Int32(i), Cell.Int64(if i < 5 then 286L else 285L)))
    collect("select distinct k from t order by k") shouldBe expected
    collect(
      "select distinct k from t order by k",
      options = QueryOptions(memoryLimitBytes = Some(1L << 40)),
    ) shouldBe expected
  }

  "the first-seen distinct path under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect("select distinct k from t order by k", small, tiny)
    }
  }

  it should "succeed for an empty input under any limit" in {
    collect("select distinct k from t where k < 0 order by k", options = tiny) shouldBe empty
  }
