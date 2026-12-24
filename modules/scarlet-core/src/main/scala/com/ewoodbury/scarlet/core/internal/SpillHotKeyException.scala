package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{NonRetryable, ScarletResourceException}

/** Thrown when a spill cannot split a single hot key and the measures are not mergable. */
private[scarlet] final class SpillHotKeyException(message: String)
    extends IllegalArgumentException(message)
    with NonRetryable
    with ScarletResourceException
