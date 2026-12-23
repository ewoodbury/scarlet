package com.ewoodbury.scarlet.execution

import org.scalatest.Suite

import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Shared columnar-execution lifecycle for the columnar execution suite family: each test runs with
 * columnar execution on, the suite's batch size, two threads and four shuffle partitions.
 * [[ConfLifecycle]] saves and restores the conf and clears the shuffle after each test. Suites
 * that run a different batch size or spill override [[testBatchSize]] or [[testSpillEnabled]]; the
 * spill default is false, the [[com.ewoodbury.scarlet.core.internal.EngineConfig]] default.
 */
trait ColumnarExecLifecycle extends ConfLifecycle:
  this: Suite =>

  protected def testBatchSize: Int = 8192

  protected def testSpillEnabled: Boolean = false

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = testBatchSize,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = testSpillEnabled,
      ),
    )
    ScarletRuntime.get.shuffle.clear()
