package com.ewoodbury.scarlet.execution

import java.nio.file.Path

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{Plan, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Setup the left, right, and full outer columnar suites share. Each test starts on
 * [[runningConf]]. Afterwards the shuffle store is cleared, the suite's original conf is restored,
 * and the sort-merge counters are reset. [[withSpill]] runs on [[spillConf]].
 */
abstract class OuterColumnarSuite(joinName: String)
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  protected val originalConf: ScarletConf = ScarletConf.get

  protected def runningConf: ScarletConf = originalConf.copy(columnarExecution = true)

  protected def shuffledConf: ScarletConf =
    originalConf.copy(columnarExecution = true, defaultShufflePartitions = 4)

  protected def spillConf: ScarletConf = shuffledConf

  override def beforeEach(): Unit =
    super.beforeEach()
    ScarletConf.set(runningConf)

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(originalConf)
    SortMergeRuns.resetForTest()
    ()

  protected def assertOuterBits(
      plan: Plan[_],
      absent: AbsentSide,
      expected: Seq[(Option[Int], Option[Int], Option[Int])],
  ): Seq[(Option[Int], Option[Int], Option[Int])] =
    SortMergeOuterFixture.assertOuterBits(plan, absent, expected, joinName)

  protected def withSpill[A](budget: Long)(body: Path => A): A =
    SortMergeOuterFixture.withSpill(spillConf, budget)(body)
