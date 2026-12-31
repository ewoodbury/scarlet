package com.ewoodbury.scarlet.core

import com.ewoodbury.scarlet.core.internal.Check

/**
 * Settings for a new `ScarletEngine`. `threads` is the number of
 * worker threads the engine owns, 1 or more; the default stays 4, as before. `spill` is `None` to
 * keep spilling off, or `Some(SpillOptions(...))` to turn it on with that shared disk cap and
 * folder.
 */
final case class EngineOptions(
    threads: Int = 4,
    spill: Option[SpillOptions] = None,
):
  Check.require(threads >= 1, s"threads must be >= 1, got $threads")
