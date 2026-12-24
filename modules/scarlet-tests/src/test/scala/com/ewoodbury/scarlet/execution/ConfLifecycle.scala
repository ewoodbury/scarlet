package com.ewoodbury.scarlet.execution

import org.scalatest.{BeforeAndAfterEach, Suite}

import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, NoOpSink}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Shared conf save/restore lifecycles. Each trait snapshots
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig]] at construction and restores it after each
 * test; suites keep their own `beforeEach` unless a lifecycle trait supplies one (e.g.
 * [[IntLongPairSupport]]). `ConfLifecycle` also clears the shuffle; `ConfLifecycleNoClear` does
 * not; `ConfLifecycleSink` additionally restores the column metrics sink. `SelectionSinkLifecycle`
 * restores the metrics sink and conf without a `beforeEach`; `SingleThreadColumnarLifecycle` runs
 * the single-thread columnar `beforeEach`.
 */
trait ConfLifecycle extends BeforeAndAfterEach:
  this: Suite =>

  protected val originalConf = EngineConfig.get

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(originalConf)
    ()

trait ConfLifecycleNoClear extends BeforeAndAfterEach:
  this: Suite =>

  protected val originalConf = EngineConfig.get

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ()

trait ConfLifecycleSink extends BeforeAndAfterEach:
  this: Suite =>
  protected val originalConf = EngineConfig.get

  override def afterEach(): Unit =
    ColumnMetrics.restore(NoOpSink)
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(originalConf)
    ()

trait SelectionSinkLifecycle extends BeforeAndAfterEach:
  this: Suite =>

  protected val original = EngineConfig.get

  override def afterEach(): Unit =
    ColumnMetrics.restore(NoOpSink)
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(original)
    ()

trait SingleThreadColumnarLifecycle extends ConfLifecycle:
  this: Suite =>

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(originalConf.copy(columnarExecution = true, threadPoolSize = 1))
