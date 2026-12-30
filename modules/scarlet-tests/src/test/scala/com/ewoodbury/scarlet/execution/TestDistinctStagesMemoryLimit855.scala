package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 855: the row-path typed distinct set is bounded by `memoryLimitBytes`.
 * `DistinctStages.attach` only builds the stage graph at plan time and retains nothing, so the
 * check lives where the distinct set is actually retained:
 * `StageExecutor.executeDistinctOperation` reserves `rows * 64L` through the query memory account
 * before deduping each shuffle partition. With columnar execution off, a bool distinct takes that
 * row path. A 1-byte limit refuses non-empty input, a generous limit and no limit keep the same
 * distinct elements, and an empty dataset estimates zero and succeeds under a 1-byte limit.
 */
class TestDistinctStagesMemoryLimit855
    extends AnyFlatSpec
    with Matchers
    with SingleThreadColumnarLifecycle:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private def rowPath[A](body: => A): A =
    val previous = EngineConfig.get
    EngineConfig.set(previous.copy(columnarExecution = false))
    try body
    finally EngineConfig.set(previous)

  "a row-path bool distinct under a 1-byte limit" should "fail with MemoryLimitExceededException" in {
    rowPath {
      intercept[MemoryLimitExceededException] {
        DatasetPlans.ofBools(Array(true, false, true, false, true), 2).distinct().collect(tiny)
      }
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    rowPath {
      DatasetPlans.ofBools(Array(true, false, true, false, true), 2).distinct().collect() shouldBe
        Vector(false, true)
      DatasetPlans
        .ofBools(Array(true, false, true, false, true), 2)
        .distinct()
        .collect(generous) shouldBe Vector(false, true)
    }
  }

  "an empty row-path distinct" should "succeed under a 1-byte limit" in {
    rowPath {
      DatasetPlans.ofBools(Array.empty[Boolean], 2).distinct().collect(tiny) shouldBe Vector
        .empty[Boolean]
    }
  }
