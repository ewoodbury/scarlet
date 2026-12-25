package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.SuiteFixtures.*

/**
 * Thread-local grouping in [[ColumnGroup.classic]]: small batches force several local tables whose
 * merges must match the row path, including null keys and null measures.
 */
class TestLocalWideGroup extends AnyFlatSpec with Matchers with WideSuiteSupport:

  override protected def wideBatchSize: Int = 3

  "thread-local grouping" should "merge duplicate keys across batches" in {
    val planned = table(
      WideInput.nullableInts(
        "k",
        Array(1, 0, 1, 2, 2, 3, 1, 2),
        Array(true, false, true, true, true, true, true, true),
      ),
      WideInput.nullableInts(
        "q",
        Array(10, 99, 1, 4, 0, 7, 2, 5),
        Array.fill(8)(true).updated(4, false),
      ),
    ).groupColumns(0, 1)
    cells(both(planned)) shouldBe cellsOf(
      List(
        Vector(Cell.Int32(1), Cell.Int64(3L), Cell.Int64(13L), Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int64(3L), Cell.Int64(9L), Cell.Int32(4), Cell.Int32(5)),
        Vector(Cell.Int32(3), Cell.Int64(1L), Cell.Int64(7L), Cell.Int32(7), Cell.Int32(7)),
      ),
    )
  }

  it should "merge a long key and wrap a long sum" in {
    val planned = table(
      WideInput.nullableLongs("k", Array(1L, 0L, 1L, 1L), Array(true, false, true, true)),
      WideInput.longs("q", Array(Long.MaxValue, 5L, 1L, 2L)),
    ).groupColumns(0, 1)
    cells(both(planned)) shouldBe cellsOf(
      List(
        Vector(
          Cell.Int64(1L),
          Cell.Int64(3L),
          Cell.Int64(Long.MaxValue + 3L),
          Cell.Int64(1L),
          Cell.Int64(Long.MaxValue),
        ),
      ),
    )
  }

  it should "fall back on high-cardinality input with every key distinct" in {
    val planned = table(
      WideInput.ints("k", Array.tabulate(40)(row => row)),
      WideInput.ints("q", Array.fill(40)(1)),
    ).groupColumns(0, 1)
    val expected = (0 until 40).toList.map { key =>
      Vector(Cell.Int32(key), Cell.Int64(1L), Cell.Int64(1L), Cell.Int32(1), Cell.Int32(1))
    }
    cells(both(planned)) shouldBe cellsOf(expected)
  }

  it should "return the merged local result when dense batches escape the sample" in {
    // Batch size 3 over 42 rows gives 14 batches; the sample reads batches 0, 4, 9 and 13,
    // which repeat one key, while every other batch holds distinct keys.
    val sampled = Set(0, 4, 9, 13)
    val keys = Array.tabulate(42)(row => if sampled.contains(row / 3) then 0 else row)
    val planned =
      table(WideInput.ints("k", keys), WideInput.ints("q", Array.fill(42)(1))).groupColumns(0, 1)
    val expected = List(
      Vector(Cell.Int32(0), Cell.Int64(12L), Cell.Int64(12L), Cell.Int32(1), Cell.Int32(1)),
    ) ++ (1 until 42)
      .filter(row => !sampled.contains(row / 3))
      .map { key =>
        Vector(Cell.Int32(key), Cell.Int64(1L), Cell.Int64(1L), Cell.Int32(1), Cell.Int32(1))
      }
      .toList
    cells(both(planned)) shouldBe cellsOf(expected)
  }

  it should "merge more groups than the first hash table" in {
    val keys = Array.tabulate(40)(row => row % 20)
    val planned =
      table(WideInput.ints("k", keys), WideInput.ints("q", Array.fill(40)(1))).groupColumns(0, 1)
    val expected = (0 until 20).toList.map { key =>
      Vector(Cell.Int32(key), Cell.Int64(2L), Cell.Int64(2L), Cell.Int32(1), Cell.Int32(1))
    }
    cells(both(planned)) shouldBe cellsOf(expected)
  }

  private def table(key: WideInput, measure: WideInput): Dataset[Row] =
    DatasetPlans.ofColumns(Vector(key, measure), 2)
