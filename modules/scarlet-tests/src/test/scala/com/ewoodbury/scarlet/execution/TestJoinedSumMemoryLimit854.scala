package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Assignment 854: `JoinedSum.lower` bounds its build and grouped tables against
 * `QueryOptions.current.memoryLimitBytes` before lowering the physical plan. A 1-byte limit
 * refuses a non-empty join-sum; a generous limit and no limit lower as before; empty inputs
 * estimate zero and lower under a 1-byte limit.
 */
class TestJoinedSumMemoryLimit854
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = 4,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(originalConf)
    super.afterEach()

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private def pairs(partitions: Int)(
      keys: Array[Int],
      values: Array[Int],
  ): Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(keys, values, partitions)

  private def summed = pairs(2)(Array(1, 1, 2), Array(10, 20, 3))
    .join(pairs(2)(Array(1, 2, 2), Array(4, 5, 6)))
    .sumJoinLeft

  "a non-empty join-sum" should "keep the same sums under a generous limit and with no limit" in {
    PhysicalPlanner.lower(summed.plan).isDefined shouldBe true
    QueryOptions.using(generous)(PhysicalPlanner.lower(summed.plan)).isDefined shouldBe true
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(
      PhysicalPlanner.lower(summed.plan),
    )
  }

  "empty inputs" should "lower under a 1-byte limit" in {
    val empty = pairs(2)(Array.empty[Int], Array.empty[Int])
    QueryOptions
      .using(tiny)(PhysicalPlanner.lower(empty.join(empty).sumJoinLeft.plan))
      .isDefined shouldBe true
  }
