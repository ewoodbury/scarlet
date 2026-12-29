package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestDivisionByZero897 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  // DuckDB returns infinity for `/` by zero, not an error. The oracle comparison cannot
  // represent infinity (sameCell goes through BigDecimal), so these pin the cells by hand,
  // as assignment 861 does for NaN and infinity results.
  private def infinity(sql: String, rows: Int, expected: Double): Unit =
    samePaths(sql, nums)._1 shouldBe List.fill(rows)(Vector(Cell.Float64(expected)))

  "division by a literal zero" should "answer infinity as a double" in {
    infinity("select 1 / 0 from nums where k = 1", 1, Double.PositiveInfinity)
    infinity("select -1 / 0 from nums where k = 1", 1, Double.NegativeInfinity)
    infinity("select k / 0 from nums", 3, Double.PositiveInfinity)
    infinity("select 1.0 / 0.0 from nums where k = 1", 1, Double.PositiveInfinity)
    infinity("select 1 / 0.0 from nums where k = 1", 1, Double.PositiveInfinity)
    infinity("select 1 / -0.0 from nums where k = 1", 1, Double.NegativeInfinity)
    infinity("select cast(1 as decimal(10, 2)) / 0 from nums where k = 1", 1, Double.PositiveInfinity)
    Sql.run("select count(*) from nums where k / 0 > 1", nums) match
      case QueryResult.Value(Some(3L), _) => succeed
      case other => fail(s"count(*) where k / 0 > 1 gave $other")
    rows("select 0 / 0 from nums where k = 1", nums, optimize = true)._1 match
      case List(Vector(Cell.Float64(value))) => value.isNaN shouldBe true
      case other => fail(s"0 / 0 gave $other")
  }

  "division by a literal zero" should "keep a null dividend null" in {
    val _ = duckPaths("select cast(null as double) / 0 from nums where k = 1", nums)
    val _ = duckPaths("select k / 0 from nums where k > 99", nums)
  }

  "modulo by a literal zero" should "refuse, as DuckDB does" in {
    refused("select 1 % 0 from nums", "divide by zero", nums)
    refused("select k % 0 from nums", "divide by zero", nums)
    refused("select mod(k, 0) from nums", "divide by zero", nums)
    refusedAtCollect("select k % (k - 1) from nums", "divide by zero", nums)
  }

  "modulo by a non-zero divisor" should "be unchanged" in {
    val _ = duckPaths("select 4 % 2 from nums where k = 1", nums)
    val _ = duckPaths("select k % (k - 1) from nums where k > 2", nums)
  }
