package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * #846 lets SQL int arithmetic that cannot throw wait for a reader, then writes `a - a / b * b`
 * for a literal `b` (|b| >= 2) as one remainder kernel that truncates toward zero like `%`. A
 * divide the fused kernel refuses — a per-row divisor, or a literal of 0, 1, or -1 — still runs
 * right away; only a zero divisor throws. These four queries pin those edges from SQL: a negative
 * remainder, literal divisors 1 and -1 with Int.MinValue, a per-row divide by zero that still
 * fails, and a remainder used twice. Each run matches the rows against the same query in plain
 * Scala and pins that the columnar path lowered and executed. Kernel choice is not visible from
 * SQL output, so the remainder kernel itself stays pinned by TestNarrowPipeline.
 */
class TestSqlIntModulo extends AnyFlatSpec with Matchers with SqlBatch:

  "a negative remainder" should "match plain Scala, truncating toward zero" in {
    val keys =
      (Array(Int.MinValue, -1000003, -24, -17, -10, -3, -1, 0, 1, 3, 10, Int.MaxValue)
        ++ Array.tabulate(300)(row => row * 31 - 4650)).distinct
    val source = table(2)(WideInput.ints("k", keys))
    val sql = "select k from t where k - k // 7 * 7 = -3 order by k"
    columnarRows(sql, source) shouldBe
      keys.sorted
        .filter(key => key % 7 == -3)
        .map(key => Vector(Cell.Int32(key)))
        .toList
  }

  "literal divisors 1 and -1" should "leave an empty remainder, Int.MinValue included" in {
    val keys =
      (Array(Int.MinValue, -1000003, -7, -1, 0, 1, 7, Int.MaxValue)
        ++ Array.tabulate(300)(row => row * 37 - 7400)).distinct
    val source = table(2)(WideInput.ints("k", keys))
    columnarRows("select k from t where k - k // 1 * 1 <> 0 order by k", source) shouldBe
      keys.sorted.filter(key => key - key / 1 * 1 != 0).map(key => Vector(Cell.Int32(key))).toList
    // `Int.MinValue / -1` overflows, so the -1 case leaves `Int.MinValue` out.
    columnarRows(
      "select k from t where k - k // (-1) * (-1) <> 0 order by k",
      table(2)(WideInput.ints("k", keys.filter(_ != Int.MinValue))),
    ) shouldBe keys
      .filter(_ != Int.MinValue)
      .sorted
      .filter(key => key - key / (-1) * (-1) != 0)
      .map(key => Vector(Cell.Int32(key)))
      .toList
    the[IllegalArgumentException] thrownBy
      columnarRows(
        "select k from t where k - k // (-1) * (-1) <> 0 order by k",
        table(2)(WideInput.ints("k", Array(Int.MinValue))),
      ) should have message "integer overflow"
  }

  "a per-row divide by zero" should "still fail, while a zero-free divisor does not" in {
    val keys = Array(10, 20, 30, 40)
    val sql = "select k, k // v as r from t order by k"
    val zeroed = table(2)(WideInput.ints("k", keys), WideInput.ints("v", Array(2, 0, 5, 10)))
    the[IllegalArgumentException] thrownBy columnarRows(sql, zeroed) should
      have message "divide by zero"
    val values = Array(2, 5, 10, 20)
    val clean = table(2)(WideInput.ints("k", keys), WideInput.ints("v", values))
    columnarRows(sql, clean) shouldBe
      keys.indices
        .map(row => Vector(Cell.Int32(keys(row)), Cell.Int32(keys(row) / values(row))))
        .toList
  }

  "a remainder used twice" should "match plain Scala across both comparisons" in {
    val keys =
      (Array(Int.MinValue, -9, -4, -1, 0, 1, 4, 6, 9, 11, Int.MaxValue)
        ++ Array.tabulate(300)(row => row * 29 - 4350)).distinct
    val source = table(2)(WideInput.ints("k", keys))
    val sql = "select k from t where k - k // 5 * 5 = 1 or k - k // 5 * 5 = 4 order by k"
    columnarRows(sql, source) shouldBe
      keys.sorted
        .filter(key => key % 5 == 1 || key % 5 == 4)
        .map(key => Vector(Cell.Int32(key)))
        .toList
  }

  /**
   * Runs the query on the columnar path and pins that the path ran: the plan lowers to a columnar
   * tree and the CountingSink saw published batches. Returns the collected rows.
   */
  private def columnarRows(
      sql: String,
      source: Map[String, Dataset[Row]],
  ): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = true))
    Sql.run(sql, source) match
      case QueryResult.Rows(result) =>
        PhysicalPlanner.lower(result.plan).isDefined shouldBe true
        val sink = new CountingSink
        val rows = ColumnMetrics.withSink(sink) {
          result.collect().toList.map(_.cells)
        }
        (sink.batchCount > 0L || sink.fusedCount > 0L) shouldBe true
        rows
      case QueryResult.Value(Some(_), _) => fail(s"expected rows: $sql")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
