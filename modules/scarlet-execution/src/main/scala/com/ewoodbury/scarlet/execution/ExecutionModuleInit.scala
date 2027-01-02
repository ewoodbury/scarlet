package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.internal.ScarletEngineAccess
import com.ewoodbury.scarlet.columnar.internal.MorselScheduler

/**
 * Initialization entry point for the execution module. [[initialize]] registers the default
 * execution service unless one is already installed, forces the morsel-executor factory to
 * register so the compatibility pool is not the Inline fallback, and installs the factory that
 * builds a [[com.ewoodbury.scarlet.api.ScarletEngine]]'s owned runtime.
 */
private[scarlet] object ExecutionModuleInit {

  /**
   * Ensures the execution module is initialized. Idempotent: a later call does not replace a
   * service that is already registered. The work runs in this method so a failure is raised by the
   * call, not cached as a failed class initialization.
   */
  def initialize(): Unit =
    MorselScheduler.bindFactory()
    DefaultExecutionService.initialize()
    BigCounterService.install()
    ScarletEngineAccess.registerEngineRuntime(ScarletEngineRuntime.create)
    ScarletJfr.installSpillHook()
}
