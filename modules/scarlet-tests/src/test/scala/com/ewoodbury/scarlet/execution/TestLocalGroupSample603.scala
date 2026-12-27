package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Measure}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** One small sample decides `shrinks` and `spreads` (603). */
final class TestLocalGroupSample603 extends AnyFlatSpec with Matchers:

  private def keyBatch(values: Array[Int]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64),
      Vector(
        Int32Column.of(values, Validity.allValid(values.length), values.length),
        Int64Column.of(
          values.map(_.toLong),
          Validity.allValid(values.length),
          values.length,
        ),
      ),
      values.length,
    )

  private def batchesOf(values: Array[Int], size: Int): Vector[ColumnBatch] =
    values.grouped(size).map(_.toArray).map(keyBatch).toVector

  private val fields = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int64),
  )

  private val query = QueryContext.of(
    EngineConfig(defaultPartitions = 4, threadPoolSize = 4),
    ScarletRuntime.get,
    QueryOptions.default,
  )

  "shrinks" should "accept few distinct keys and reject all-distinct keys" in {
    val repeated = batchesOf(Array.tabulate(10000)(row => row % 3), 1000)
    LocalGroup.shrinks(repeated, Vector(0), 10000, 4) shouldBe true
    val distinct = batchesOf(Array.tabulate(10000)(identity), 1000)
    LocalGroup.shrinks(distinct, Vector(0), 10000, 4) shouldBe false
  }

  it should "see repeats of clustered keys inside the sample windows" in {
    val clustered = batchesOf(Array.tabulate(10000)(row => row / 100), 1000)
    LocalGroup.shrinks(clustered, Vector(0), 10000, 4) shouldBe true
  }

  "spreads" should "accept a key that fills every bucket and reject a skewed one" in {
    val spread = batchesOf(Array.tabulate(10000)(row => row % 5000), 1000)
    LocalGroup.spreads(spread, 0, 4) shouldBe true
    val skewed = batchesOf(Array.tabulate(10000)(row => row % 3), 1000)
    LocalGroup.spreads(skewed, 0, 4) shouldBe false
  }

  "partials" should "fold low-cardinality input and scatter high-cardinality input" in {
    val repeated = batchesOf(Array.tabulate(10000)(row => row % 3), 1000)
    val partials = LocalGroup.partials(
      repeated,
      fields,
      Vector(0),
      Vector(Measure.Sum(1)),
      query,
    ) { (run, runFields) =>
      val (outFields, batch) = WideGroup
        .listed(run, runFields, Vector(0), Vector(Measure.Sum(1)))
        .getOrElse(WideGroupList.aggregate(run, runFields, Vector(0), Vector(Measure.Sum(1))))
      (outFields, batch)
    }
    partials.isDefined shouldBe true
    val distinct = batchesOf(Array.tabulate(10000)(identity), 1000)
    val scattered = LocalGroup.partials(
      distinct,
      fields,
      Vector(0),
      Vector(Measure.Sum(1)),
      query,
    ) { (run, runFields) =>
      val (outFields, batch) = WideGroup
        .listed(run, runFields, Vector(0), Vector(Measure.Sum(1)))
        .getOrElse(WideGroupList.aggregate(run, runFields, Vector(0), Vector(Measure.Sum(1))))
      (outFields, batch)
    }
    scattered.isDefined shouldBe false
  }
