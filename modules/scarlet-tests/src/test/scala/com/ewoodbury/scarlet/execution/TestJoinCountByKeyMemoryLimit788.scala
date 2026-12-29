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
 * Assignment 788: `JoinCountByKey` reserves an estimate of both `JoinKeyCount` tables plus the
 * output arrays against the active query's memory account. With no limit the counts are unchanged;
 * a 1-byte limit fails with [[MemoryLimitExceededException]] and never spills.
 */
class TestJoinCountByKeyMemoryLimit788 extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  private val left = pairs(Array(1, 2, 1), Array(10, 20, 30))
  private val right = pairs(Array(1, 2, 3), Array(100, 200, 300))

  private def count(options: QueryOptions): Map[Int, Int] =
    DatasetPlans(left.join(right).countByKey.plan).collect(options).toMap

  "join countByKey" should "count the join with no limit" in {
    count(QueryOptions()) shouldBe Map(1 -> 2, 2 -> 1)
  }

  it should "fail with MemoryLimitExceededException under a 1-byte limit" in {
    val thrown = intercept[MemoryLimitExceededException] {
      val _ = count(QueryOptions(memoryLimitBytes = Some(1L)))
    }
    thrown.limitBytes shouldBe 1L
  }

  it should "succeed under a generous limit" in {
    count(QueryOptions(memoryLimitBytes = Some(1L << 40))) shouldBe Map(1 -> 2, 2 -> 1)
  }

  it should "release the reservation after success and after failure" in {
    val _ = count(QueryOptions(memoryLimitBytes = Some(1L << 40)))
    val thrown = intercept[MemoryLimitExceededException] {
      val _ = count(QueryOptions(memoryLimitBytes = Some(1L)))
    }
    thrown.limitBytes shouldBe 1L
    count(QueryOptions(memoryLimitBytes = Some(1L << 40))) shouldBe Map(1 -> 2, 2 -> 1)
  }

  it should "count an empty input with no limit" in {
    val empty = pairs(Array.emptyIntArray, Array.emptyIntArray)
    DatasetPlans(left.join(empty).countByKey.plan).collect(QueryOptions()).toMap shouldBe
      Map.empty[Int, Int]
    DatasetPlans(empty.join(right).countByKey.plan).collect(QueryOptions()).toMap shouldBe
      Map.empty[Int, Int]
  }

  it should "keep today's behavior for null keys" in {
    val withNulls = DatasetPlans.fromIterable(
      Seq(
        SuiteFixtures.intPair(SuiteFixtures.boxedInt(1), SuiteFixtures.boxedInt(10)),
        SuiteFixtures.intPair(SuiteFixtures.absentInt, SuiteFixtures.boxedInt(9)),
        SuiteFixtures.intPair(SuiteFixtures.boxedInt(2), SuiteFixtures.boxedInt(20)),
      ),
      1,
    )
    DatasetPlans(withNulls.join(right).countByKey.plan).collect(QueryOptions()).toMap shouldBe
      Map(1 -> 1, 2 -> 1)
  }
