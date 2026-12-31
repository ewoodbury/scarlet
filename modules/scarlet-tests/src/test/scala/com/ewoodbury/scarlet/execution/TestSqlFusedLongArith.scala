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
 * #765 fuses SQL long arithmetic into per-row function steps in NarrowPipeline: long add, sub,
 * mul, and literal divide (|divisor| >= 2) evaluate as one per-row function, and a compare with at
 * least one fused integral side becomes one selection test. These three queries close the coverage
 * gaps the advisory review named for the fused path: a cast of a fused value, a compare with
 * per-row values on both sides, and nested divide at the long edge. Each runs the SQL query and
 * matches the rows against the same query computed in plain Scala over the same input. Each run
 * also pins that the columnar path lowered and executed: the plan lowers to a columnar tree, and a
 * CountingSink saw published batches. Per-row function execution versus identical column kernels
 * is not distinguishable from SQL output, so fusion semantics stay pinned by TestNarrowPipeline.
 */
class TestSqlFusedLongArith extends AnyFlatSpec with Matchers with SqlBatch:

  "a cast of fused long arithmetic" should "match plain Scala, negatives and extremes included" in {
    val keys =
      (Array(Long.MinValue, Long.MaxValue, -1000003L, -7L, -3L, -1L, 0L, 1L, 3L, 7L, 1000003L)
        ++ Array.tabulate(300)(row => row.toLong * 31L - 4650L)).distinct
    val source = table(2)(WideInput.longs("k", keys))
    val sql = "select k, cast(k - k // 7 * 7 as int) as r from t order by k"
    columnarRows(sql, source) shouldBe
      keys.sorted
        .map(key => Vector(Cell.Int64(key), Cell.Int32((key - key / 7 * 7).toInt)))
        .toList
  }

  "a compare with per-row values on both sides" should "match plain Scala, neither side literal" in {
    val count = 400
    val keys = Array.tabulate(count)(row => row.toLong * 37L - 7400L)
    val values = Array.tabulate(count)(row => (row.toLong * 137L) % 1009L - 500L)
    val source = table(2)(WideInput.longs("k", keys), WideInput.longs("v", values))
    val sql = "select k, v from t where k // 3 > v - 1 order by k"
    columnarRows(sql, source) shouldBe
      keys.indices
        .filter(index => keys(index) / 3 > values(index) - 1)
        .map(index => Vector(Cell.Int64(keys(index)), Cell.Int64(values(index))))
        .toList
  }

  "nested divide" should "match plain Scala with negatives and Long.MinValue + 1" in {
    val keys =
      (Array(Long.MinValue + 1, -1000000L, -6L, -3L, -1L, 0L, 1L, 3L, 6L, 1000000L)
        ++ Array.tabulate(300)(row => row.toLong * 29L - 4350L)).distinct
    val source = table(2)(WideInput.longs("k", keys))
    val sql = "select k from t where (k // 3) // 2 <> 0 order by k"
    columnarRows(sql, source) shouldBe
      keys.sorted
        .filter(key => (key / 3) / 2 != 0)
        .map(key => Vector(Cell.Int64(key)))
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
