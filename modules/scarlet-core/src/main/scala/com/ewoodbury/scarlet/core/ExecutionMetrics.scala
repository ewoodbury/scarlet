package com.ewoodbury.scarlet.core

import scala.concurrent.duration.FiniteDuration

/**
 * What one measured action ran and published. The counters come from the action's own query-scoped
 * metrics sink, so two concurrent measured actions never mix numbers, and from the query's memory
 * account at the end of the action, before the job releases.
 *
 *   - `wallTime` covers the action itself, not context setup or job release.
 *   - `outputRows` is the number of result rows where the action returns rows, and `None` where it
 *     returns a scalar (a count).
 *   - `peakAccountedBytes` is the peak the query's `MemoryAccount` accounted: the group, sort, and
 *     live column-batch working sets that reserved. It is not a heap measurement and does not
 *     count driver-side collections or unreserved buffers.
 *   - `spillFileCount` and `spillByteCount` are the spill files and bytes the query published.
 *     Both are zero when the query never spilled.
 *   - `publishedBatches` is the number of column batches the query published. A row-only run
 *     publishes none.
 *   - `columnarPath` is the path the planner chose for the plan the action ran: `true` when the
 *     columnar lowering accepted it, `false` when the plan runs on rows. It is the same decision
 *     `explain` reports, not a trace of kernels that ran after a mid-execution fallback.
 */
final case class ExecutionMetrics(
    wallTime: FiniteDuration,
    outputRows: Option[Long],
    peakAccountedBytes: Long,
    spillFileCount: Long,
    spillByteCount: Long,
    publishedBatches: Long,
    columnarPath: Boolean,
)
