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
 *   - `queryId` identifies the run: the query context's job id, in decimal. It is the id the
 *     public [[QueryMetricsListener]] events report for the same run. `""` when a metrics value
 *     was built without a query context.
 *   - `inputRows` is the rows present in the plan's source partitions when the run started: the
 *     sum across every leaf source, so a join counts both sides. `-1` when the run did not count
 *     input rows.
 *   - `fallbackCount` is the number of columnar kernels that refused at run time and the run fell
 *     back to rows — the mid-execution fallbacks `columnarPath` does not trace. A plan the planner
 *     routed to rows from the start contributes zero here; `columnarPath` is `false` for it.
 */
final case class ExecutionMetrics(
    wallTime: FiniteDuration,
    outputRows: Option[Long],
    peakAccountedBytes: Long,
    spillFileCount: Long,
    spillByteCount: Long,
    publishedBatches: Long,
    columnarPath: Boolean,
    queryId: String = "",
    inputRows: Long = -1L,
    fallbackCount: Int = 0,
)
