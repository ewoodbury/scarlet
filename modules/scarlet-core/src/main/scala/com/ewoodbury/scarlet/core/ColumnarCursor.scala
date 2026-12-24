package com.ewoodbury.scarlet.core

import com.ewoodbury.scarlet.core.internal.BatchedColumnarCursor

/**
 * A forward-only, closeable cursor over [[ColumnarBatch]] partitions.
 *
 * `hasNext` and `next` behave like an [[Iterator]]. [[close]] is idempotent. After close, after an
 * error, or after the last batch is consumed, `hasNext` is false and `next` throws
 * [[NoSuchElementException]]; an implementation releases the resources it holds at that point.
 */
trait ColumnarCursor extends Iterator[ColumnarBatch] with AutoCloseable

object ColumnarCursor:

  /** A cursor over `batches` in order. Close is idempotent and also runs at the last batch. */
  def of(batches: Vector[ColumnarBatch]): ColumnarCursor =
    new BatchedColumnarCursor(batches)
