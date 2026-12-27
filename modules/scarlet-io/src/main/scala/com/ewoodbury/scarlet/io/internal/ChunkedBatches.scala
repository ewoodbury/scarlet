package com.ewoodbury.scarlet.io.internal

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Shared state for the chunked batch iterators. A chunk is finalized lazily on the first
 * [[hasNext]] or [[next]] after the previous chunk was taken, and the iterator closes its source
 * at the end of the stream, on [[close]], and on a read failure. After [[close]] further reads are
 * refused.
 */
// The iterator state (pending chunk, closed, exhausted) is the loop state of the batch stream.
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[io] abstract class ChunkedBatches extends Iterator[Vector[WideInput]] with AutoCloseable:

  private var pending: Option[Vector[WideInput]] = None
  private var closed = false
  private var exhausted = false

  final def hasNext: Boolean =
    if exhausted then false
    else if closed then throw new IllegalStateException("the batch iterator is closed")
    else
      if pending.isEmpty then fill()
      pending.isDefined

  final def next(): Vector[WideInput] =
    if !hasNext then throw new NoSuchElementException("no more batches")
    pending match
      case Some(batch) =>
        pending = None
        batch
      case None => throw new NoSuchElementException("no more batches")

  final def close(): Unit =
    if !closed then
      closed = true
      pending = None
      closeSource()

  protected def closeSource(): Unit

  protected def fill(): Unit

  protected final def publish(rows: Int)(inputs: => Vector[WideInput]): Unit =
    if rows == 0 then
      exhausted = true
      close()
    else pending = Some(inputs)

  /** Reads one chunk, publishing it on success and closing the source on a read failure. */
  protected final def fillSafely(read: => Int)(inputs: => Vector[WideInput]): Unit =
    try publish(read)(inputs)
    catch
      case NonFatal(error) =>
        try close()
        catch case NonFatal(closing) => error.addSuppressed(closing)
        throw error
