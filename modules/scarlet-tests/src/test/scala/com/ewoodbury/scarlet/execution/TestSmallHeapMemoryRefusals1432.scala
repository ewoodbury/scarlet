package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1432: the TPC-H SF10 queries that refused at small heaps in the memory comparison
 * (Q10, Q13, Q18) now finish or refuse cleanly. These tests pin the clean refusal: a join/group
 * that does not fit a small `memoryLimitBytes` fails with [[MemoryLimitExceededException]], never
 * with `OutOfMemoryError`, and a generous limit returns the same rows.
 */
class TestSmallHeapMemoryRefusals1432 extends AnyFlatSpec with Matchers with SqlBatch:

  private val keys = (1 to 2000).toArray
  private val customers = DatasetPlans.ofColumns(
    Vector(WideInput.ints("k", keys), WideInput.strings("name", keys.map(n => s"n$n"))),
    1,
  )
  private val orders = DatasetPlans.ofColumns(
    Vector(WideInput.ints("k", keys), WideInput.doubles("amount", keys.map(_.toDouble))),
    1,
  )
  private val tables = Map("customers" -> customers, "orders" -> orders)

  private def run(sql: String, options: QueryOptions): List[Vector[Cell]] =
    Sql.run(sql, tables, Seq.empty, options) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows, got $other")

  private val joinGroup =
    "select c.name, sum(o.amount) as total from customers c join orders o on o.k = c.k " +
      "group by c.name order by c.name"
  private val joinGroupHaving =
    "select c.name, sum(o.amount) as total from customers c join orders o on o.k = c.k " +
      "group by c.name having sum(o.amount) > 0 order by c.name"
  private val groupOnly = "select k, count(*) as n from orders group by k order by k"

  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  "a join and group" should "succeed under a generous limit" in {
    val rows = run(joinGroup, generous)
    rows.length shouldBe 2000
    rows.headOption shouldBe Some(Vector(Cell.Utf8("n1"), Cell.Float64(1.0)))
  }

  it should "fail with MemoryLimitExceededException under a tiny limit" in {
    val thrown = intercept[MemoryLimitExceededException] {
      run(joinGroup, QueryOptions(memoryLimitBytes = Some(1L)))
    }
    thrown.limitBytes shouldBe 1L
  }

  "a join and group with HAVING" should "fail with MemoryLimitExceededException under a tiny limit" in {
    intercept[MemoryLimitExceededException] {
      run(joinGroupHaving, QueryOptions(memoryLimitBytes = Some(1L)))
    }
  }

  "a group only" should "fail with MemoryLimitExceededException under a tiny limit" in {
    intercept[MemoryLimitExceededException] {
      run(groupOnly, QueryOptions(memoryLimitBytes = Some(1L)))
    }
  }
