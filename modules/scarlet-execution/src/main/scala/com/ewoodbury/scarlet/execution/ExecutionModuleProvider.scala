package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.internal.ExecutionModuleSpi

/** Service provider that initializes execution when api loads it on the module path. */
private[scarlet] final class ExecutionModuleProvider extends ExecutionModuleSpi:
  def initialize(): Unit = ExecutionModuleInit.initialize()
