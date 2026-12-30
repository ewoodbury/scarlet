package com.ewoodbury.scarlet.core

/**
 * Thrown when a query needs more memory than all queries of the process may hold together, which
 * the system property `scarlet.memory.limit` sets, or when a query with a
 * [[QueryOptions.memoryLimitBytes]] limit reserves past it: the accounted working set would exceed
 * the limit. The message names the limit and the observed bytes, and both are public fields. The
 * failure is [[NonRetryable]], so no task retries it. The limit bounds the working set the query
 * accounts, not the whole heap; spill, when enabled, moves data out of the account and keeps the
 * query under it.
 */
final class MemoryLimitExceededException private (
    val limitBytes: Long,
    val observedBytes: Long,
    message: String,
) extends IllegalArgumentException(message)
    with NonRetryable
    with ScarletResourceException:

  def this(limitBytes: Long, observedBytes: Long) = this(
    limitBytes,
    observedBytes,
    s"query memory limit exceeded: accounted working set is $observedBytes bytes, limit is $limitBytes bytes",
  )

private[scarlet] object MemoryLimitExceededException:
  /** The same refusal by something other than the query's own limit, which `message` names. */
  def of(limit: Long, observed: Long, message: String): MemoryLimitExceededException =
    new MemoryLimitExceededException(limit, observed, message)
