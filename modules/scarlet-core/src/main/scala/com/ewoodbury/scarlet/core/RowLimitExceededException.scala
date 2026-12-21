package com.ewoodbury.scarlet.core

/**
 * Thrown when a query's input rows or returned rows pass [[QueryOptions.maxInputRows]] or
 * [[QueryOptions.maxResultRows]]. The message names which limit tripped and both counts. The
 * failure is [[NonRetryable]], so no task retries it. `None` on either option keeps today's
 * unbounded behavior. A count or other scalar aggregate returns one value, so
 * [[QueryOptions.maxResultRows]] does not bound it; [[QueryOptions.maxInputRows]] still does.
 */
final class RowLimitExceededException(
    val limitRows: Long,
    val observedRows: Long,
    input: Boolean,
) extends IllegalArgumentException(
      s"query ${if input then "input" else "result"} row limit exceeded: " +
        s"observed $observedRows rows, limit is $limitRows rows",
    )
    with NonRetryable
    with ScarletResourceException
