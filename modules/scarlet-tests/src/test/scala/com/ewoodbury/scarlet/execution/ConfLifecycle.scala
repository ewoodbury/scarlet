package com.ewoodbury.scarlet.execution

import org.scalatest.{BeforeAndAfterEach, Suite}

import com.ewoodbury.scarlet.columnar.{ColumnMetrics, NoOpSink}
import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Shared conf save/restore lifecycles. Each trait snapshots [[ScarletConf]] at construction and
 * restores it after each test; suites keep their own `beforeEach` unless a lifecycle trait supplies
 * one (e.g. [[IntLongPairSupport]]). `ConfLifecycle` also clears the shuffle;
 * `ConfLifecycleNoClear` does not; `ConfLifecycleSink` additionally restores the column metrics
 * sink.
 */
trait ConfLifecycle extends BeforeAndAfterEach:
  this: Suite =>

  protected val originalConf = ScarletConf.get

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(originalConf)
    ()

trait ConfLifecycleNoClear extends BeforeAndAfterEach:
  this: Suite =>

  protected val originalConf = ScarletConf.get

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ()

trait ConfLifecycleSink extends BeforeAndAfterEach:
  this: Suite =>
  protected val originalConf = ScarletConf.get

  override def afterEach(): Unit =
    ColumnMetrics.restore(NoOpSink)
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(originalConf)
    ()
