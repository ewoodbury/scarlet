package com.ewoodbury.scarlet.core

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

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

private[scarlet] final class BatchedColumnarCursor(batches: Vector[ColumnarBatch])
    extends ColumnarCursor:
  private val remaining = new AtomicReference[Iterator[ColumnarBatch]](batches.iterator)
  private val open = new AtomicBoolean(true)

  def hasNext: Boolean =
    if !open.get() then false
    else
      val iterator = remaining.get()
      val more = iterator.hasNext
      if !more then close()
      more

  def next(): ColumnarBatch =
    if !open.get() then throw new NoSuchElementException("columnar cursor is closed")
    val iterator = remaining.get()
    if !iterator.hasNext then
      close()
      throw new NoSuchElementException("columnar cursor is exhausted")
    val batch = iterator.next()
    if !iterator.hasNext then close()
    batch

  def close(): Unit =
    if open.compareAndSet(true, false) then remaining.set(Iterator.empty[ColumnarBatch])
