package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

class TestGlobalSort extends AnyFlatSpec with Matchers {
  private val toDataset: [T] => (seq: Seq[T]) => Dataset[T] = [T] =>
    (seq: Seq[T]) => DatasetPlans(Plan.Source(Seq(Partition(seq))))

  "Global sort planning" should "allocate a range-partitioned shuffle using default partitions" in {
    ScarletRuntime.get.shuffle.clear()
    val ds = toDataset(Seq(5, 3, 9, 1, 7)).sortBy(identity)

    val graph = StageBuilder.buildStageGraph(ds.plan)
    val sortStageInfoOpt =
      graph.stages.values.find(_.wideOp.exists(_.isInstanceOf[SortByWideOp[?, ?]]))
    sortStageInfoOpt.isDefined shouldBe true
    val sortStageInfo = sortStageInfoOpt.get

    sortStageInfo.isShuffleStage shouldBe true
    // The sort stage should read from a shuffle of the prior stage with configured partition count
    val expectedN = EngineConfig.get.defaultPartitions
    val inputN: Seq[Int] = sortStageInfo.inputSources.collect {
      case StageBuilder.ShuffleInput(_, _, n) => n
    }
    assert(inputN.nonEmpty)
    inputN.headOption shouldBe Some(expectedN)
  }

  it should "produce a globally sorted result on skewed datasets" in {
    ScarletRuntime.get.shuffle.clear()
    val skew = Seq.fill(500)(0) ++ (1 to 1000) ++ Seq.fill(300)(1000) ++ (200 to 400)
    val ds = toDataset(skew)
    val result = ds.sortBy(identity).collect().toSeq
    result shouldBe skew.sorted
  }

  it should "sort by a custom key across multiple partitions" in {
    ScarletRuntime.get.shuffle.clear()
    val data = Seq("aaaa", "b", "ccc", "dd", "e", "fffff", "gg")
    val ds = toDataset(data)
    val result = ds.sortBy(_.length).collect().toSeq
    result.map(_.length) shouldBe data.map(_.length).sorted
  }
}
