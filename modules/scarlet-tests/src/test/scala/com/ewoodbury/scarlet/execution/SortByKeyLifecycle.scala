package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Shared lifecycle for the int and long sortByKey suites: columnar execution is on before each
 * test, then [[ConfLifecycle]] restores the conf and clears the shuffle, and the suite resets its
 * own run counters. The int-key suite resets none; the long-key suite resets both rank-split run
 * objects, whose counters the long suite's spill tests read.
 */
trait SortByKeyLifecycle extends AnyFlatSpec with Matchers with RowPathSupport with ConfLifecycle:

  /** Resets this suite's rank-split run counters; the int-key suite has none. */
  protected def resetRuns(): Unit

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(originalConf.copy(columnarExecution = true))
    ScarletRuntime.get.shuffle.clear()

  override def afterEach(): Unit =
    super.afterEach()
    resetRuns()
    ()
