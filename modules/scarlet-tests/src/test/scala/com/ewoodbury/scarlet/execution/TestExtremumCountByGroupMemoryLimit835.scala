package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Assignment 835: `CountByGroup` (staged and fused paths) and `ExtremumByGroup` reserve their
 * group key tables against the query's memory account. With no limit the folds are unchanged; a
 * 1-byte limit fails with [[MemoryLimitExceededException]] and an empty input estimates zero, so
 * it succeeds under any limit.
 */
class TestExtremumCountByGroupMemoryLimit835
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  private val saved = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(saved.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(saved)
    ()

  private def pairs(keys: Array[Int], values: Array[Int]): Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(keys, values, 2)

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  "the staged countByKey" should "count with no limit and with a generous limit" in {
    val data = pairs(Array(1, 2, 1, 2, 3), Array(10, 20, 30, 40, 50))
    DatasetPlans(data.countByKey.plan).collect(QueryOptions()).toMap shouldBe Map(
      1 -> 2,
      2 -> 2,
      3 -> 1,
    )
    DatasetPlans(data.countByKey.plan).collect(generous).toMap shouldBe Map(1 -> 2, 2 -> 2, 3 -> 1)
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val data = pairs(Array(1, 2, 1, 2, 3), Array(10, 20, 30, 40, 50))
    val thrown = intercept[MemoryLimitExceededException] {
      val _ = DatasetPlans(data.countByKey.plan).collect(tiny)
    }
    thrown.limitBytes shouldBe 1L
  }

  "the fused countByKey" should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val rows = 40000
    val data = pairs(Array.tabulate(rows)(row => row % 200), Array.tabulate(rows)(row => row))
    val thrown = intercept[MemoryLimitExceededException] {
      val _ = DatasetPlans(data.countByKey.plan).collect(tiny)
    }
    thrown.limitBytes shouldBe 1L
  }

  it should "count above the fused threshold with no limit and with a generous limit" in {
    val rows = 40000
    val data = pairs(Array.tabulate(rows)(row => row % 200), Array.tabulate(rows)(row => row))
    DatasetPlans(data.countByKey.plan).collect(QueryOptions()).toMap shouldBe
      (0 until 200).map(key => key -> 200).toMap
    DatasetPlans(data.countByKey.plan).collect(generous).toMap shouldBe
      (0 until 200).map(key => key -> 200).toMap
  }

  "minByKey" should "fold with no limit and with a generous limit" in {
    val data = pairs(Array(1, 2, 1, 2, 3), Array(5, 3, 4, 8, 0))
    DatasetPlans(data.minByKey.plan).collect(QueryOptions()).toMap shouldBe Map(
      1 -> 4,
      2 -> 3,
      3 -> 0,
    )
    DatasetPlans(data.minByKey.plan).collect(generous).toMap shouldBe Map(1 -> 4, 2 -> 3, 3 -> 0)
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val data = pairs(Array(1, 2, 1, 2, 3), Array(5, 3, 4, 8, 0))
    intercept[MemoryLimitExceededException] {
      val _ = DatasetPlans(data.minByKey.plan).collect(tiny)
    }
  }

  it should "succeed for an empty input under any limit" in {
    val empty = pairs(Array.emptyIntArray, Array.emptyIntArray)
    DatasetPlans(empty.minByKey.plan).collect(tiny).toMap shouldBe Map.empty[Int, Int]
    DatasetPlans(empty.countByKey.plan).collect(tiny).toMap shouldBe Map.empty[Int, Int]
  }
