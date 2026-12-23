package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Shared pair sources and binder setup for the binding suites that plan-and-shape or binder-ask
 * assertions run under. The three pair sources are the ones [[BindingCases]] publishes; the
 * element sources stay per suite. Each test starts on the original conf with columnar execution on
 * and the binder's ask counter reset.
 */
trait BindingSources extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  protected val originalConf: EngineConfig = EngineConfig.get

  protected val intPairs = BindingCases.intPairs

  protected val longPairs = BindingCases.longPairs

  protected val stringPairs = BindingCases.stringPairs

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(originalConf.copy(columnarExecution = true))
    PlanInfo.resetChooseCallsForTest()

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ()
