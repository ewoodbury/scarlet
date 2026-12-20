package com.ewoodbury.scarlet.core

/**
 * Thrown when a query with a [[QueryOptions.memoryLimitBytes]] limit reserves past it: the
 * accounted working set would exceed the limit. The message names the limit and the observed
 * bytes, and both are public fields. The failure is [[NonRetryable]], so no task retries it. The
 * limit bounds the working set the query accounts, not the whole heap; spill, when enabled, moves
 * data out of the account and keeps the query under it.
 */
final class MemoryLimitExceededException(val limitBytes: Long, val observedBytes: Long)
    extends IllegalArgumentException(
      s"query memory limit exceeded: accounted working set is $observedBytes bytes, limit is $limitBytes bytes",
    )
    with NonRetryable
    with ScarletResourceException
