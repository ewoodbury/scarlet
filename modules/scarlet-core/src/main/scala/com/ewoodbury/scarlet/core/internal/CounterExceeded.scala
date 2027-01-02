package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{NonRetryable, ScarletResourceException}

/**
 * A counter that would not fit the columnar kernel. The message names the limit, so a wrapped
 * `Int` cannot be reported as a row count.
 */
private[scarlet] final class CounterExceeded(
    what: String,
    val observedRows: Long,
    val limitRows: Long,
) extends IllegalArgumentException(
      s"$what reached $observedRows rows, limit is $limitRows rows",
    )
    with NonRetryable
    with ScarletResourceException
