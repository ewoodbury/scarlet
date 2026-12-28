package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.execution.SqlFixtures.columns
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 679: hash-join build tables and wide group tables are reserved against the query's
 * memory account, so a `memoryLimitBytes` limit fails the query with
 * [[MemoryLimitExceededException]] instead of growing without bound.
 */
class TestMemoryLimit679 extends AnyFlatSpec with Matchers:

  private val joinTables: Map[String, Dataset[Row]] = Map(
    "left" -> columns(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.ints("lv", Array(10, 20, 30, 40)),
    ),
    "right" -> columns(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.ints("rv", Array(100, 200, 300, 400)),
    ),
  )

  private val groupTables: Map[String, Dataset[Row]] = Map(
    "t" -> columns(
      WideInput.ints("k", Array(1, 1, 2, 2, 3, 3, 4, 4)),
      WideInput.ints("v", Array(1, 2, 3, 4, 5, 6, 7, 8)),
    ),
  )

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))

  "a hash join under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    val result = Sql.run(
      "select l.id, l.lv, r.rv from left l join right r on l.id = r.id order by l.id",
      joinTables,
      Seq.empty,
      tiny,
    )
    intercept[MemoryLimitExceededException] {
      result match
        case QueryResult.Rows(rows) => rows.collect()
        case other => fail(s"expected rows, got $other")
    }
  }

  it should "match the oracle with no limit" in {
    val result = Sql.run(
      "select l.id, l.lv, r.rv from left l join right r on l.id = r.id order by l.id",
      joinTables,
    )
    result match
      case QueryResult.Rows(rows) =>
        rows
          .collect()
          .toList
          .map(_.cells)
          .shouldBe(
            List(
              Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
              Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(200)),
              Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int32(300)),
              Vector(Cell.Int32(4), Cell.Int32(40), Cell.Int32(400)),
            ),
          )
      case other => fail(s"expected rows, got $other")
  }

  "a grouped query under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    val result = Sql.run(
      "select k, count(*) as n from t group by k order by k",
      groupTables,
      Seq.empty,
      tiny,
    )
    intercept[MemoryLimitExceededException] {
      result match
        case QueryResult.Rows(rows) => rows.collect()
        case other => fail(s"expected rows, got $other")
    }
  }

  it should "match the oracle with no limit" in {
    val result = Sql.run("select k, count(*) as n from t group by k order by k", groupTables)
    result match
      case QueryResult.Rows(rows) =>
        rows
          .collect()
          .toList
          .map(_.cells)
          .shouldBe(
            List(
              Vector(Cell.Int32(1), Cell.Int64(2L)),
              Vector(Cell.Int32(2), Cell.Int64(2L)),
              Vector(Cell.Int32(3), Cell.Int64(2L)),
              Vector(Cell.Int32(4), Cell.Int64(2L)),
            ),
          )
      case other => fail(s"expected rows, got $other")
  }
