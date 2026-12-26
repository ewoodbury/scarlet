package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** A lone integer `SUM` over an Int32 column stays on the columnar path. */
class TestWideSumInt32
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = ClickBenchSlice.partitions,
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  "WideSum.longColumn" should "sum an Int32 column without falling back to rows" in {
    val planned: Dataset[Row] = ClickBenchSlice.scan()
    WideSum.longColumn(planned.plan, 1, QueryContext.compatibility) shouldBe Some(
      ClickBenchSlice.sumWidth,
    )
    planned.sumLongColumn(1) shouldBe ClickBenchSlice.sumWidth
  }
