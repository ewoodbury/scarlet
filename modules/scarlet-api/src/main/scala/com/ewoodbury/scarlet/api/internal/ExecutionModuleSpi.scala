package com.ewoodbury.scarlet.api.internal

/** Internal service that lets api load execution's initialization on the module path. */
private[scarlet] trait ExecutionModuleSpi:
  /** Initializes the execution module. Idempotent. */
  def initialize(): Unit
