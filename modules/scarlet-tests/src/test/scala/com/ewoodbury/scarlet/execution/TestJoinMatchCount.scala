package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Row-path equality for an int shuffle-hash count.
 *
 * The cross-engine shape is the two filters, keys `row % 1024`, and ten probe copies of each key.
 * An owned int-pair count multiplies per-key counts. `collect` still writes the matches.
 */
class TestJoinMatchCount
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with JoinCrossSupport:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 64,
        defaultPartitions = 4,
        threadPoolSize = 2,
        spillEnabled = false,
      ),
    )

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ScarletRuntime.get.shuffle.clear()
    ()

  "filter-join" should "match the row path on the cross-engine shape" in {
    val rows = 4096
    val groups = 1024
    val copies = 10
    val keys = Array.tabulate(rows)(row => row % groups)
    val values = Array.tabulate(rows)(row => row - 2000)
    val left = DatasetPlans
      .ofIntPairs(keys, values, 2)
      .filterKeys((key: Int) => key % 3 != 0)
      .filterValues((value: Int) => value >= 0)
    val width = copies * groups
    val right = DatasetPlans.ofIntPairs(
      Array.tabulate(width)(row => row % groups),
      Array.tabulate(width)(row => row % 100),
      2,
    )
    val joined = left.join(right)
    val columnarRows = joined.collect().toSeq
    val rowRows = row(joined.collect().toSeq)

    columnarRows should contain theSameElementsAs rowRows
    joined.count() shouldBe rowRows.size.toLong
    joined.count() shouldBe row(joined.count())
  }

  it should "count an empty build, a miss, and duplicate build keys" in {
    val present = DatasetPlans.ofIntPairs(Array(1, 1, 2), Array(10, 11, 20), 2)
    val empty = DatasetPlans.ofIntPairs(Array.empty[Int], Array.empty[Int], 2)
    val miss = DatasetPlans.ofIntPairs(Array(8, 9), Array(1, 2), 2)
    val duplicated = DatasetPlans.ofIntPairs(Array(1, 1), Array(100, 101), 1)

    empty.join(present).count() shouldBe 0L
    empty.join(present).count() shouldBe row(empty.join(present).count())
    present.join(empty).count() shouldBe 0L
    present.join(empty).count() shouldBe row(present.join(empty).count())
    present.join(miss).count() shouldBe 0L
    present.join(miss).count() shouldBe row(present.join(miss).count())
    present.join(duplicated).count() shouldBe 4L
    present.join(duplicated).count() shouldBe row(present.join(duplicated).count())
  }

  it should "match the cross-engine cardinality at both scales" in {
    counted(1000000) shouldBe 3330360L
    counted(10000000) shouldBe 33281390L
  }

  it should "count a null build value as a match" in {
    val left = DatasetPlans.fromIterable(
      Seq(intPair(boxedInt(1), boxedInt(10)), intPair(boxedInt(1), absentInt)),
      1,
    )
    val right = DatasetPlans.ofIntPairs(Array(1), Array(7), 1)
    val joined = left.join(right)

    joined.count() shouldBe 2L
    joined.count() shouldBe row(joined.count())
    joined.collect().toSeq should contain theSameElementsAs row(joined.collect().toSeq)
  }

  private def counted(rows: Int): Long =
    crossJoin(rows).count()
