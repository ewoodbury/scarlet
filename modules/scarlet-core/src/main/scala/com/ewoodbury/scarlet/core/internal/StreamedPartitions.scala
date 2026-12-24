package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, Row}

/**
 * Lazy batches of a bound table scan, consumed once in batch order. The engine's streaming scan
 * path recognizes this partition sequence so it can pull, limit, and close the cursor without
 * materializing the whole scan first.
 */
private[scarlet] trait StreamedPartitions extends Seq[Partition[Row]]:
  /** Columns of every batch, in schema order. */
  def schema: Vector[ColumnField]

  /** Closes the cursor. Idempotent. */
  def close(): Unit
