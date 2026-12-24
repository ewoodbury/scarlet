package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * `countByKey` under `mapPartitions` keeps the count batch.
 *
 * The tail does not lower. [[PhysicalPlanner.lower]] has no root for it, and the tag is not the
 * route. A whole-plan row rerun matches the checksum and publishes nothing. The bound child has to
 * publish a batch. `countByKey` of an `Int => Long` `mapValues` lowers the same way, and that tail
 * keeps the count batch. `take` is not this shape.
 */
class TestMixedTail
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with MixedPairSupport:

  private val saved = EngineConfig.get

  override def beforeEach(): Unit =
    EngineConfig.set(saved.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(saved)
    ()

  "countByKey under mapPartitions" should "publish the count batch and match rows" in {
    val counted = mixedPairs.countByKey
    val tailed = bump(counted)
    PhysicalPlanner.lower(tailed.plan, QueryContext.compatibility).isEmpty shouldBe true
    PhysicalPlanner.lower(tailed.plan) shouldBe Option.empty[PhysicalOp]
    PhysicalPlanner.lower(counted.plan).isDefined shouldBe true

    val child = new CountingSink
    val childRan = ColumnMetrics.withSink(child) {
      ScarletRuntime.get.shuffle.clear()
      TypedActs.tryRun(counted.plan).isDefined
    }
    childRan shouldBe true
    child.batchCount should be > 0L

    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      tailed.collect()
    }
    val expected = row(tailed.collect())
    sink.batchCount shouldBe child.batchCount
    sink.batchCount should be > 0L
    found.toMap shouldBe Map(1 -> 3, 2 -> 2, 3 -> 2)
    found.toMap shouldBe expected.toMap
    CrossEngineShapes.pairChecksum(found) shouldBe CrossEngineShapes.pairChecksum(expected)
  }

  "countByKey of Int => Long under mapPartitions" should "publish the count batch and match rows" in {
    val counted = mixedPairs.mapValues[Int, Int, Long]((value: Int) => value.toLong).countByKey
    val tailed = bump(counted)
    PhysicalPlanner.lower(tailed.plan, QueryContext.compatibility).isEmpty shouldBe true
    PhysicalPlanner.lower(counted.plan).map(_.shape) shouldBe Some(
      "CountByKey(Exchange(IntLongMapValue(Scan)))",
    )
    PhysicalPlanner.lower(tailed.plan) shouldBe Option.empty[PhysicalOp]

    val child = new CountingSink
    val childRan = ColumnMetrics.withSink(child) {
      ScarletRuntime.get.shuffle.clear()
      TypedActs.tryRun(counted.plan).isDefined
    }
    childRan shouldBe true
    child.batchCount should be > 0L

    val sink = new CountingSink
    val found = ColumnMetrics.withSink(sink) {
      ScarletRuntime.get.shuffle.clear()
      tailed.collect()
    }
    val expected = row(tailed.collect())
    sink.batchCount shouldBe child.batchCount
    sink.batchCount should be > 0L
    found.toMap shouldBe Map(1 -> 3, 2 -> 2, 3 -> 2)
    found.toMap shouldBe expected.toMap
    CrossEngineShapes.pairChecksum(found) shouldBe CrossEngineShapes.pairChecksum(expected)
  }

  /** One added to each count. The row function has to run; the raw counts are not this map. */
  private def bump(counts: Dataset[(Int, Int)]): Dataset[(Int, Int)] =
    counts.mapPartitions { (rows: Iterator[(Int, Int)]) =>
      rows.map { case (key, count) => (key, count + 1) }
    }
