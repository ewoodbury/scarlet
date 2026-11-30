package com.ewoodbury.scarlet.core

/** Thrown when a spill cannot split a single hot key and the measures are not mergable. */
final class SpillHotKeyException(message: String)
    extends IllegalArgumentException(message)
    with NonRetryable
