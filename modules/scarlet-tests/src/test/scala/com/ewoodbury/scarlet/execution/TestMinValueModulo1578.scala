package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * 1578: `MinValue % -1` with a column divisor is 0, as DuckDB returns, for Int and Long. The SQL
 * `%` expands to `a - (a / b) * b`, and the division refuses `MinValue / -1`, so the columnar
 * plan must take a remainder kernel for the expanded shape instead of evaluating the division.
 * `MinValue / -1` itself must keep refusing.
 */
class TestMinValueModulo1578 extends AnyFlatSpec with Matchers with SqlBatch:

  "int % with a column divisor" should "return 0 for MinValue % -1 on both paths" in {
    val dividends = Array(Int.MinValue, -7, -1, 0, 1, 7, Int.MaxValue)
    val divisors = Array(-1, 1, -2, 2, -7, 7, 3)
    val source = table(2)(WideInput.ints("k", dividends), WideInput.ints("v", divisors))
    val expected = dividends.zip(divisors).map((k, v) => Vector(Cell.Int32(k % v))).toList
    rows("select k % v as r from t", source, columnar = true) shouldBe expected
    rows("select k % v as r from t", source, columnar = false) shouldBe expected
  }

  "long % with a column divisor" should "return 0 for MinValue % -1 on both paths" in {
    val dividends = Array(Long.MinValue, -7L, -1L, 0L, 1L, 7L, Long.MaxValue)
    val divisors = Array(-1L, 1L, -2L, 2L, -7L, 7L, 3L)
    val source = table(2)(WideInput.longs("k", dividends), WideInput.longs("v", divisors))
    val expected = dividends.zip(divisors).map((k, v) => Vector(Cell.Int64(k % v))).toList
    rows("select k % v as r from t", source, columnar = true) shouldBe expected
    rows("select k % v as r from t", source, columnar = false) shouldBe expected
  }

  "mod() with a column divisor" should "return 0 for MinValue % -1" in {
    val source = table(2)(
      WideInput.ints("k", Array(Int.MinValue, -5, 5)),
      WideInput.ints("v", Array(-1, 2, -2)),
    )
    rows("select mod(k, v) as r from t", source, columnar = true) shouldBe
      Vector(Cell.Int32(0), Cell.Int32(-1), Cell.Int32(1)).map(Vector(_)).toList
    rows("select mod(k, v) as r from t", source, columnar = false) shouldBe
      Vector(Cell.Int32(0), Cell.Int32(-1), Cell.Int32(1)).map(Vector(_)).toList
  }

  "k % v under a CASE with a long divisor" should "skip the zero-divisor rows" in {
    val dividends = Array(Long.MinValue, -5L, 0L, 5L, 7L)
    val divisors = Array(-1L, 2L, 0L, 0L, 3L)
    val source = table(2)(WideInput.longs("k", dividends), WideInput.longs("v", divisors))
    val expected = Vector(
      Vector(Cell.Int64(0L)),
      Vector(Cell.Int64(-1L)),
      Vector(Cell.Int64(-1L)),
      Vector(Cell.Int64(-1L)),
      Vector(Cell.Int64(1L)),
    ).toList
    List(true, false).foreach { columnar =>
      rows(
        "select case when v = 0 then -1 else k % v end as r from t",
        source,
        columnar,
      ) shouldBe expected
    }
  }

  "division by -1" should "still refuse MinValue on both paths" in {
    val intSource = table(2)(
      WideInput.ints("k", Array(Int.MinValue)),
      WideInput.ints("v", Array(-1)),
    )
    List(true, false).foreach { columnar =>
      EngineConfig.set(base.copy(columnarExecution = columnar))
      val thrown = the[IllegalArgumentException] thrownBy rows(
        "select k // v as q from t",
        intSource,
        columnar,
      )
      thrown.getMessage shouldBe "integer overflow"
    }
    val longSource = table(2)(
      WideInput.longs("k", Array(Long.MinValue)),
      WideInput.longs("v", Array(-1L)),
    )
    List(true, false).foreach { columnar =>
      EngineConfig.set(base.copy(columnarExecution = columnar))
      val thrown = the[IllegalArgumentException] thrownBy rows(
        "select k // v as q from t",
        longSource,
        columnar,
      )
      thrown.getMessage shouldBe "integer overflow"
    }
  }

  private def rows(
      sql: String,
      source: Map[String, Dataset[Row]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, source) match
      case QueryResult.Rows(result) => result.collect().toList.map(_.cells)
      case QueryResult.Value(Some(_), _) => fail("expected rows")
      case QueryResult.Value(None, _) => fail("expected rows")
