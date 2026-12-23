package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Shared int-pair widening sources and conf switches for the foundation chain and lock suites. */
trait FoundationPaths
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with RowPathSupport:

  protected val saved: EngineConfig = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(saved.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()
    PlanInfo.resetChooseCallsForTest()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(saved)
    ()

  /** Present positive ints. Two partitions. Key 1 sits in both partitions. */
  protected def intPairs: Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), 2)

  /** Int value widened to long, with no filter under the map. */
  protected def widened: Dataset[(Int, Long)] =
    intPairs.mapValues[Int, Int, Long]((value: Int) => value.toLong)

  protected def lowered(plan: Plan[?]): PhysicalOp =
    PhysicalPlanner.lower(plan, QueryContext.compatibility).getOrElse(fail("plan did not lower"))

  /** Columnar execution on for one collect, then the previous conf. */
  protected def columnar[A](body: => A): A =
    val previous = EngineConfig.get
    try
      EngineConfig.set(previous.copy(columnarExecution = true))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      EngineConfig.set(previous)
      ScarletRuntime.get.shuffle.clear()

  /** Row collect. Restores the previous conf. Columnar execution does not stay off. */
