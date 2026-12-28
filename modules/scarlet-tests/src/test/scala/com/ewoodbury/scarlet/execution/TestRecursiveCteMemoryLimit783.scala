package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 783: recursive CTE accumulation is bounded by `memoryLimitBytes`. Each retained row
 * prices at `8 * fields + 16` bytes, the same per-row price `SqlShared` uses; the seed and every
 * union are checked, and a pass fails with [[MemoryLimitExceededException]] naming the limit and
 * the observed bytes. With no limit, or a generous one, results are unchanged.
 */
class TestRecursiveCteMemoryLimit783 extends AnyFlatSpec with Matchers with SqlBatch:

  private def tables: Map[String, Dataset[Row]] =
    Map("ids" -> SqlTables.ints("id", Array(1, 2, 3)))

  private val countTo3 =
    """with recursive t as (
      |  select id from ids where id = 1
      |  union all
      |  select id + 1 as id from t where id < 3
      |)
      |select id from t order by id""".stripMargin

  private def run(
      sql: String,
      input: Map[String, Dataset[Row]],
      options: QueryOptions = QueryOptions.default,
  ): List[Vector[Cell]] =
    Sql.run(sql, input, Seq.empty, options) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private val expected3 =
    List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))

  "a recursive union all" should "match today with no limit" in {
    run(countTo3, tables) shouldBe expected3
  }

  it should "succeed under a generous limit" in {
    run(countTo3, tables, QueryOptions(memoryLimitBytes = Some(1L << 40))) shouldBe expected3
  }

  it should "fail with MemoryLimitExceededException under a tiny limit" in {
    val thrown = intercept[MemoryLimitExceededException] {
      run(countTo3, tables, QueryOptions(memoryLimitBytes = Some(1L)))
    }
    thrown.limitBytes shouldBe 1L
    // The seed alone is 1 row x (8 x 1 field + 16) = 24 bytes.
    thrown.observedBytes shouldBe 24L
  }

  it should "fail when an accumulation passes a bounded limit" in {
    val thrown = intercept[MemoryLimitExceededException] {
      run(countTo3, tables, QueryOptions(memoryLimitBytes = Some(48L)))
    }
    thrown.limitBytes shouldBe 48L
    // Seed (24) and first union (48) fit; the second union reaches 3 rows = 72 bytes.
    thrown.observedBytes shouldBe 72L
  }

  it should "succeed when the step is empty immediately" in {
    val sql =
      """with recursive t as (
        |  select id from ids where id = 1
        |  union all
        |  select id + 1 as id from t where id < 1
        |)
        |select id from t""".stripMargin
    run(sql, tables, QueryOptions(memoryLimitBytes = Some(48L))) shouldBe
      List(Vector(Cell.Int32(1)))
  }

  it should "keep nulls under a generous limit" in {
    val sql =
      """with recursive t as (
        |  select id from nums
        |  union all
        |  select id + 1 as id from t where id = 1
        |)
        |select id from t order by id""".stripMargin
    val input = Map("nums" -> SqlTables.nullableId)
    run(sql, input, QueryOptions(memoryLimitBytes = Some(1L << 40))) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(2)),
      Vector(Cell.Null),
    )
  }
