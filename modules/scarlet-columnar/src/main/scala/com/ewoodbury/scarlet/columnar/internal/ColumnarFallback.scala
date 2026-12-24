package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.NonRetryable

/**
 * A shape the columnar path declines on purpose, so the caller can use the row path.
 *
 * This is a dedicated control exception, not a [[ClassCastException]].
 * `com.ewoodbury.scarlet.execution.PhysicalPlanner.tryRun` and the related try-paths catch only
 * this type and return `None`. A user or kernel [[ClassCastException]] is not a decline and
 * propagates. A closed kernel that will not run an input in memory is [[ClosedKernelRefusal]], not
 * this decline, and the action fails.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
private[scarlet] final class ColumnarFallback(message: String)
    extends RuntimeException(message, null, false, false)
    with NonRetryable

/**
 * A closed-kernel operator will not run this input in memory.
 *
 * This does not extend [[ClassCastException]]. [[ColumnarFallback]] is a decline the row path can
 * run. This refusal is not one of those declines, so the action fails instead of rerunning on
 * rows. `rows` is the row count charged to the table, `bytes` is the in-memory estimate, and
 * `budget` is the byte budget that estimate exceeded. A spill file may already exist for an
 * earlier piece of the same input. The store is deleted, and the action still fails.
 */
private[scarlet] final class ClosedKernelRefusal(val rows: Long, val bytes: Long, val budget: Long)
    extends RuntimeException(
      s"$rows input rows ($bytes bytes) exceed the $budget byte budget",
    )
    with NonRetryable
