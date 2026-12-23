package com.ewoodbury.scarlet.execution

import org.scalatest.Suite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.SuiteFixtures.cells
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Shared conf lifecycle and row comparison for the wide operator suites. `beforeEach` initializes
 * the execution modules, enables columnar execution at `wideBatchSize` with `widePartitions`
 * shuffle partitions, and clears the shuffle. `both` collects the same plan with columnar
 * execution on and off and compares the sorted cell views.
 */
trait WideSuiteSupport extends ConfLifecycle with Matchers:
  this: Suite =>

  protected def wideBatchSize: Int = 8192

  protected def widePartitions: Int = 4

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = wideBatchSize,
        threadPoolSize = 2,
        defaultPartitions = widePartitions,
        spillEnabled = false,
      ),
    )
    ScarletRuntime.get.shuffle.clear()

  protected def both(planned: Dataset[Row]): List[Row] =
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
    val columnar = planned.collect().toList
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    val rows = planned.collect().toList
    cells(columnar) shouldBe cells(rows)
    columnar
