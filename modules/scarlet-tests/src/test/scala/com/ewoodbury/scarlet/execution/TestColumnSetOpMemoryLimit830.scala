package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 830: `ColumnSetOp.run` estimates the retained working set from the total row count
 * and field count, then reserves it against the query's `MemoryAccount` before `WideUnique`
 * builds its hash sets, so a `memoryLimitBytes` limit fails with
 * [[MemoryLimitExceededException]] instead of growing without bound. A 1-byte limit refuses a
 * non-empty set op, a generous limit and no limit keep today's rows, and an empty input estimates
 * zero and succeeds under any limit.
 */
class TestColumnSetOpMemoryLimit830 extends AnyFlatSpec with Matchers:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> columns(
      WideInput.ints("k", Array(2, 1, 2, 1, 3)),
      WideInput.ints("v", Array(10, 20, 30, 40, 50)),
    ),
    "empty" -> columns(WideInput.ints("k", Array.emptyIntArray)),
  )

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private def collect(sql: String, options: QueryOptions = QueryOptions()): List[Vector[Cell]] =
    Sql.run(sql, tables, Seq.empty, options) match
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  "an INTERSECT under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect("select k from t intersect select k from t order by k", tiny)
    }
  }

  it should "keep its rows with no limit and with a generous limit" in {
    val expected = List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))
    collect("select k from t intersect select k from t order by k") shouldBe expected
    collect("select k from t intersect select k from t order by k", generous) shouldBe expected
  }

  "an EXCEPT under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect("select k, v from t except select k, v from t order by k", tiny)
    }
  }

  it should "keep its rows with no limit and with a generous limit" in {
    collect("select k, v from t except select k, v from t order by k") shouldBe List.empty[
      Vector[Cell]
    ]
    collect(
      "select k, v from t except select k, v from t order by k",
      generous,
    ) shouldBe List.empty[Vector[Cell]]
  }

  "an INTERSECT ALL under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      collect("select k from t intersect all select k from t order by k", tiny)
    }
  }

  it should "keep its rows with no limit and with a generous limit" in {
    val expected = List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    collect("select k from t intersect all select k from t order by k") shouldBe expected
    collect("select k from t intersect all select k from t order by k", generous) shouldBe expected
  }

  "a set op with both arms empty under a tiny memory limit" should "succeed, estimating zero" in {
    collect("select k from empty intersect select k from empty order by k", tiny) shouldBe List
      .empty[Vector[Cell]]
    collect("select k from empty except select k from empty order by k", tiny) shouldBe List.empty[
      Vector[Cell]
    ]
  }
