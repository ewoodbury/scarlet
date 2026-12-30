package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Measure}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** One walk serves both `shrinks` and `spreads` for a multi-key group (621). */
final class TestLocalGroupSample621 extends AnyFlatSpec with Matchers:

  private def twoKeyBatch(first: Array[Int], second: Array[Int]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(first, Validity.allValid(first.length), first.length),
        Int32Column.of(second, Validity.allValid(second.length), second.length),
        Int64Column.of(
          first.map(_.toLong),
          Validity.allValid(first.length),
          first.length,
        ),
      ),
      first.length,
    )

  private def batchesOf(first: Array[Int], second: Array[Int], size: Int): Vector[ColumnBatch] =
    first
      .grouped(size)
      .zip(second.grouped(size))
      .map((a, b) => twoKeyBatch(a.toArray, b.toArray))
      .toVector

  private val fields = Vector(
    ColumnField("k1", ColumnKind.Int32),
    ColumnField("k2", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int64),
  )

  private val query = QueryContext.of(
    EngineConfig(defaultPartitions = 4, threadPoolSize = 4),
    ScarletRuntime.get,
    QueryOptions.default,
  )

  private def fold(
      run: Seq[ColumnBatch],
      runFields: Vector[ColumnField],
  ): (Vector[ColumnField], ColumnBatch) =
    val (outFields, batch) = WideGroup
      .listed(run, runFields, Vector(0, 1), Vector(Measure.Sum(2)))
      .getOrElse(WideGroupList.aggregate(run, runFields, Vector(0, 1), Vector(Measure.Sum(2))))
    (outFields, batch)

  "a multi-key group" should "shrink on the full keys while the first key alone does not spread" in {
    val input = batchesOf(
      Array.tabulate(10000)(row => row % 3),
      Array.tabulate(10000)(row => row % 5),
      1000,
    )
    LocalGroup.shrinks(input, Vector(0, 1), 10000, 4) shouldBe true
    // The first key has only three values, so a first-key split cannot fill four buckets.
    LocalGroup.spreads(input, 0, 4) shouldBe false
  }

  "a multi-key group with a spreading first key" should "spread on the first key after shrinks" in {
    val input = batchesOf(
      Array.tabulate(10000)(row => row % 5000),
      Array.tabulate(10000)(row => row % 7),
      1000,
    )
    LocalGroup.shrinks(input, Vector(0, 1), 10000, 4) shouldBe false
    LocalGroup.spreads(input, 0, 4) shouldBe true
  }

  "a single-key group" should "answer shrinks and spreads from the same key set" in {
    val repeated = batchesOf(
      Array.tabulate(10000)(row => row % 3),
      Array.tabulate(10000)(row => row % 3),
      1000,
    )
    LocalGroup.shrinks(repeated, Vector(0), 10000, 4) shouldBe true
    LocalGroup.spreads(repeated, 0, 4) shouldBe false
  }

  "partials" should "fold a low-cardinality multi-key group and scatter a high-cardinality one" in {
    val repeated = batchesOf(
      Array.tabulate(10000)(row => row % 3),
      Array.tabulate(10000)(row => row % 5),
      1000,
    )
    LocalGroup
      .partials(repeated, fields, Vector(0, 1), Vector(Measure.Sum(2)), query)(fold)
      .isDefined shouldBe true
    val distinct = batchesOf(
      Array.tabulate(10000)(identity),
      Array.tabulate(10000)(identity),
      1000,
    )
    LocalGroup
      .partials(distinct, fields, Vector(0, 1), Vector(Measure.Sum(2)), query)(fold)
      .isDefined shouldBe false
  }
