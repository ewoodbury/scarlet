package com.ewoodbury.scarlet.io

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.WideInput

/**
 * The chunked CSV read: an iterator of column chunks, each holding at most `chunkRows` rows. The
 * file is read record by record into the shared column builders; `next` finalizes one chunk and
 * the builders are reset for the next, so the iterator holds one chunk plus the parse buffers,
 * never the file. A record is never split across chunks; one longer than `chunkRows` simply
 * finishes a chunk of one row.
 *
 * The iterator closes its stream at the end of the file and on [[close]]; a parse failure closes
 * it too, so a failed chunk read never leaks the file handle. After [[close]] the iterator refuses
 * further reads.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[io] final class CsvBatches private[io] (
    scanner: CsvScanner,
    builders: Array[ColumnBuilder],
    chunkRows: Int,
) extends Iterator[Vector[WideInput]]
    with AutoCloseable:

  private var pending: Option[Vector[WideInput]] = None
  private var closed = false
  private var exhausted = false

  def hasNext: Boolean =
    if exhausted then false
    else if closed then throw new IllegalStateException("the batch iterator is closed")
    else
      if pending.isEmpty then fill()
      pending.isDefined

  def next(): Vector[WideInput] =
    if !hasNext then throw new NoSuchElementException("no more batches")
    pending match
      case Some(batch) =>
        pending = None
        batch
      case None => throw new NoSuchElementException("no more batches")

  def close(): Unit =
    if !closed then
      closed = true
      pending = None
      scanner.close()

  private def fill(): Unit =
    builders.foreach(_.reset())
    var rows = 0
    try while rows < chunkRows && scanner.readRecord() do rows += 1
    catch
      case NonFatal(error) =>
        close()
        throw error
    if rows == 0 then
      exhausted = true
      close()
    else pending = Some(builders.map(_.input).toVector)
