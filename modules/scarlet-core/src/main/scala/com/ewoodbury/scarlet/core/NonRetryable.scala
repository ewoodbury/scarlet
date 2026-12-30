package com.ewoodbury.scarlet.core

/**
 * Marker for failures that `RetryPolicy` must never retry, even when the exception type is listed
 * in `retryableExceptions`.
 */
private[scarlet] trait NonRetryable

/** Thrown when work is submitted to or left running on a morsel pool that has been shut down. */
