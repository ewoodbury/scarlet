package com.ewoodbury.scarlet.core.internal

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import com.ewoodbury.scarlet.core.{ColumnarBatch, ColumnarCursor}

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
