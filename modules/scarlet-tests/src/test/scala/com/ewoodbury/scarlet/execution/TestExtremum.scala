package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.GroupByKey
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{AggKind, Partition, Plan, Rel}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * `minByKey` and `maxByKey` against the row path.
 *
 * A null key is dropped. A null value is skipped. A key whose values are all null emits no row.
 * `groupByKey` is not this operator.
 */
class TestExtremum extends AnyFlatSpec with Matchers with BeforeAndAfterEach with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()
    GroupByKey.resetValueListsBuilt()

  "minByKey" should "match the row fold across partitions" in {
    val data = pairs()
    GroupByKey.resetValueListsBuilt()
    PhysicalPlanner.lower(data.minByKey.plan).map(_.shape) shouldBe Some(
      "WideGroupList(Scan)",
    )
    data.minByKey.collect().toMap shouldBe Map(1 -> 3, 2 -> -4, 3 -> 0)
    GroupByKey.valueListsBuilt shouldBe 0L
    onRows(data.minByKey.collect().toMap) shouldBe Map(1 -> 3, 2 -> -4, 3 -> 0)
  }

  "maxByKey" should "match the row fold across partitions" in {
    val data = pairs()
    PhysicalPlanner.lower(data.maxByKey.plan).map(_.shape) shouldBe Some(
      "WideGroupList(Scan)",
    )
    data.maxByKey.collect().toMap shouldBe Map(1 -> 9, 2 -> 8, 3 -> 0)
    onRows(data.maxByKey.collect().toMap) shouldBe Map(1 -> 9, 2 -> 8, 3 -> 0)
  }

  it should "fold locally when the pairs are already hashed" in {
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false, defaultPartitions = 2))
      ScarletRuntime.get.shuffle.clear()
      val hashed = pairs().partitionBy(2)
      hashed.minByKey.collect().toMap shouldBe Map(1 -> 3, 2 -> -4, 3 -> 0)
      hashed.maxByKey.collect().toMap shouldBe Map(1 -> 9, 2 -> 8, 3 -> 0)
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
  }

  it should "keep the extreme int" in {
    val data =
      DatasetPlans.ofIntPairs(Array(1, 1, 2, 2), Array(Int.MinValue, 1, Int.MaxValue, -1), 2)
    data.minByKey.collect().toMap shouldBe Map(1 -> Int.MinValue, 2 -> -1)
    data.maxByKey.collect().toMap shouldBe Map(1 -> 1, 2 -> Int.MaxValue)
  }

  it should "drop a null key and skip a null value" in {
    val data = nullPairs()
    data.minByKey.collect().toMap shouldBe Map(1 -> 4, 5 -> 1)
    data.maxByKey.collect().toMap shouldBe Map(1 -> 5, 5 -> 3)
    onRows(data.minByKey.collect().toMap) shouldBe Map(1 -> 4, 5 -> 1)
    onRows(data.maxByKey.collect().toMap) shouldBe Map(1 -> 5, 5 -> 3)
    data.groupByKey.plan match
      case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), _) => succeed
      case other => fail(s"groupByKey became $other")
  }

  private def pairs(): Dataset[(Int, Int)] =
    DatasetPlans.ofIntPairs(Array(1, 2, 1, 3, 2, 1), Array(5, 8, 3, 0, -4, 9), 2)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def nullPairs(): Dataset[(Int, Int)] =
    def cell(key: Any, value: Any): (Any, Any) = (key, value)
    val source = Plan.Source(
      Seq(
        Partition(Seq(cell(1, 4), cell(null, 9), cell(5, 1), cell(1, 5), cell(7, null))),
        Partition(Seq(cell(5, 3), cell(2, null), cell(null, 8), cell(7, null))),
      ),
    )
    DatasetPlans(source.asInstanceOf[Plan[(Int, Int)]])

  private def onRows[A](body: => A): A =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
