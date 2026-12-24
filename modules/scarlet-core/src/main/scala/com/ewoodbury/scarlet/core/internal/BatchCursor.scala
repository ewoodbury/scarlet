package com.ewoodbury.scarlet.core.internal

import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{ColumnarBatch, ColumnarCursor}

/**
 * A [[ColumnarCursor]] over owned column chunks.
 *
 * `limit` stops the cursor after that many rows and closes the underlying iterator. `None` reads
 * every chunk. Close is idempotent.
 */
private[scarlet] object BatchCursor:

  def fromInputs(
      batches: Iterator[Vector[WideInput]] & AutoCloseable,
      limit: Option[Long],
  ): ColumnarCursor =
    limit.foreach { rows =>
      require(rows >= 0L, s"limit $rows must not be negative")
    }
    new InputBatchCursor(batches, limit)

private final class InputBatchCursor(
    batches: Iterator[Vector[WideInput]] & AutoCloseable,
    limit: Option[Long],
) extends ColumnarCursor:

  private val readRows = new AtomicLong(0L)
  private val open = new AtomicBoolean(true)

  def hasNext: Boolean =
    if !open.get() then false
    else if limit.exists(readRows.get() >= _) then
      close()
      false
    else if batches.hasNext then true
    else
      close()
      false

  def next(): ColumnarBatch =
    if !hasNext then throw new NoSuchElementException("columnar cursor is exhausted")
    val table = WideColumns(batches.next())
    val kept = limit match
      case Some(cap) =>
        val left = cap - readRows.get()
        if left <= 0L then
          close()
          throw new NoSuchElementException("columnar cursor is exhausted")
        else if left < table.length.toLong then table.slice(0, left.toInt)
        else table
      case None => table
    val _ = readRows.addAndGet(kept.length.toLong)
    if limit.exists(readRows.get() >= _) then close()
    ColumnarBatch.fromColumns(kept)

  def close(): Unit =
    if open.compareAndSet(true, false) then batches.close()
