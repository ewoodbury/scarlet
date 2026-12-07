package com.ewoodbury.scarlet.execution

import org.scalatest.{BeforeAndAfterEach, Suite}

import com.ewoodbury.scarlet.core.ScarletConf

/** Batch 4, two threads, spill off. Suites that vary one flag call `base.copy`. */
trait SqlBatch extends BeforeAndAfterEach:
  this: Suite =>

  protected val original: ScarletConf = ScarletConf.get
  protected val base: ScarletConf =
    original.copy(
      columnarExecution = true,
      columnarBatchSize = 4,
      threadPoolSize = 2,
      defaultShufflePartitions = 2,
      spillEnabled = false,
    )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()
