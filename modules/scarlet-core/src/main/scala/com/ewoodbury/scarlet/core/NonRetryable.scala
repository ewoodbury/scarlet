package com.ewoodbury.scarlet.core

import java.util.concurrent.RejectedExecutionException

/**
 * Marker for failures that [[RetryPolicy]] must never retry, even when the exception type is
 * listed in `retryableExceptions`.
 */
trait NonRetryable

/** Thrown when work is submitted to or left running on a morsel pool that has been shut down. */
private[scarlet] final class MorselPoolClosed
    extends RejectedExecutionException("morsel pool closed")
    with NonRetryable
