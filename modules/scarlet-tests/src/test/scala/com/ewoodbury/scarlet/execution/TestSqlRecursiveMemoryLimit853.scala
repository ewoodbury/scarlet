package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 853: `SqlRecursive.rows` bounds accumulated CTE rows against
 * `QueryOptions.current.memoryLimitBytes`. The production check landed with assignment 783
 * (`checkBound`, pricing each retained row at `8 * fieldCount + 16` bytes, checked for the seed
 * and every union step). This suite pins the 853 acceptance cases: a 1-byte limit refuses a
 * non-empty recursive CTE, a generous limit and no limit return the same rows, and an empty seed
 * estimates zero and succeeds under a 1-byte limit.
 */
class TestSqlRecursiveMemoryLimit853 extends AnyFlatSpec with Matchers with SqlBatch:

  private def tables: Map[String, Dataset[Row]] =
    Map("ids" -> SqlTables.ints("id", Array(1, 2, 3)))

  private val countTo3 =
    """with recursive t as (
      |  select id from ids where id = 1
      |  union all
      |  select id + 1 as id from t where id < 3
      |)
      |select id from t order by id""".stripMargin

  private val emptySeed =
    """with recursive t as (
      |  select id from ids where id = 99
      |  union all
      |  select id + 1 as id from t where id < 3
      |)
      |select id from t""".stripMargin

  private def run(
      sql: String,
      options: QueryOptions = QueryOptions.default,
  ): List[Vector[Cell]] =
    Sql.run(sql, tables, Seq.empty, options) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private val expected3 =
    List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3)))

  "a non-empty recursive CTE" should "match today with no limit and with a generous limit" in {
    run(countTo3) shouldBe expected3
    run(countTo3, QueryOptions(memoryLimitBytes = Some(1L << 40))) shouldBe expected3
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val thrown = intercept[MemoryLimitExceededException] {
      run(countTo3, QueryOptions(memoryLimitBytes = Some(1L)))
    }
    thrown.limitBytes shouldBe 1L
  }

  "an empty seed" should "succeed under a 1-byte limit" in {
    run(emptySeed, QueryOptions(memoryLimitBytes = Some(1L))) shouldBe List.empty[Vector[Cell]]
  }
