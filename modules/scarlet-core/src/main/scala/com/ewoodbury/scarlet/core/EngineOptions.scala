package com.ewoodbury.scarlet.core

import com.ewoodbury.scarlet.core.internal.Check.require

/**
 * Settings for a new [[com.ewoodbury.scarlet.api.ScarletEngine]]. `threads` is the number of
 * worker threads the engine owns, 1 or more; the default stays 4, as before.
 */
final case class EngineOptions(threads: Int = 4):
  require(threads >= 1, s"threads must be >= 1, got $threads")
