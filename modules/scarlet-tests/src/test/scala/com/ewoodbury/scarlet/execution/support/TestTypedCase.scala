package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.exceptions.TestFailedException

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.WideGroup
import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** The [[TypedCase]] harness passes good rows and fails each kind of wrong row. */
class TestTypedCase extends TypedCaseSuite with BeforeAndAfterEach:

  private val original = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(original.copy(columnarExecution = true, threadPoolSize = 1))

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(original)

  override protected def counters: Map[String, () => Long] =
    Map("WideGroup.aggregateCallsForTest" -> (() => WideGroup.aggregateCallsForTest.toLong))

  private def pairs = DistCollection.ofIntPairs(Array(1, 1, 2), Array(10, 20, 30), 2)

  private val counted = TypedCase(
    "count",
    () => pairs.countByKey,
    Seq((1, 2), (2, 1)),
    shape = Some(Some("WideGroup(Scan)")),
    // The grouped count runs once per shuffle bucket, so one collect folds the whole width.
    probes = Seq("WideGroup.aggregateCallsForTest" -> ScarletConf.get.defaultShufflePartitions.toLong),
  )

  table("harness")(
    counted,
    TypedCase("ordered", () => pairs.sortByIntKey, Seq((1, 10), (1, 20), (2, 30)), ordered = true),
  )

  "a wrong expected row" should "fail" in {
    intercept[TestFailedException](check(counted.copy(expected = Seq((1, 2), (2, 2)))))
  }

  "an unknown probe" should "fail" in {
    intercept[TestFailedException](check(counted.copy(probes = Seq("Missing.callsForTest" -> 0L))))
  }

  "a wrong probe delta" should "fail" in {
    intercept[TestFailedException](
      check(counted.copy(probes = Seq("WideGroup.aggregateCallsForTest" -> 0L))),
    )
  }

  "a wrong shape" should "fail, and a pinned decline fails on a lowered plan" in {
    intercept[TestFailedException](check(counted.copy(shape = Some(Some("CountByKey(Scan)")))))
    intercept[TestFailedException](check(counted.copy(shape = Some(None))))
  }

  "an unordered table row" should "fail when the multiset differs" in {
    intercept[TestFailedException](check(counted.copy(expected = Seq((1, 2)))))
  }

  "the columnar run" should "stay columnar, and a pinned decline still fails, under a row-path suite conf" in {
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    check(counted)
    intercept[TestFailedException](check(counted.copy(shape = Some(None))))
    ScarletConf.get.columnarExecution shouldBe false
  }
