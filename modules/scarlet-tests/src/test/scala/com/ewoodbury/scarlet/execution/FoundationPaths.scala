package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Plan, ScarletConf}
import com.ewoodbury.scarlet.execution.schema.{ColumnBinding, Describe}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Shared int-pair widening sources and conf switches for the foundation chain and lock suites. */
trait FoundationPaths extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  protected val saved: ScarletConf = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ScarletConf.set(saved.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()
    ColumnBinding.resetChooseCallsForTest()

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(saved)
    ()

  /** Present positive ints. Two partitions. Key 1 sits in both partitions. */
  protected def intPairs: DistCollection[(Int, Int)] =
    DistCollection.ofIntPairs(Array(1, 2, 1, 3), Array(10, 20, 30, 40), 2)

  /** Int value widened to long, with no filter under the map. */
  protected def widened: DistCollection[(Int, Long)] =
    intPairs.mapValues[Int, Int, Long]((value: Int) => value.toLong)

  protected def describe(plan: Plan[_]): Describe.Described =
    Describe.describe(plan, QueryContext.compatibility).getOrElse(fail("plan did not lower"))

  /** Columnar execution on for one collect, then the previous conf. */
  protected def columnar[A](body: => A): A =
    val previous = ScarletConf.get
    try
      ScarletConf.set(previous.copy(columnarExecution = true))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(previous)
      ScarletRuntime.get.shuffle.clear()

  /** Row collect. Restores the previous conf. Columnar execution does not stay off. */
  protected def row[A](body: => A): A =
    val previous = ScarletConf.get
    try
      ScarletConf.set(previous.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(previous)
      ScarletRuntime.get.shuffle.clear()
