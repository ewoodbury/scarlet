package com.ewoodbury.scarlet.io

import java.io.BufferedReader

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.WideInput

/**
 * The chunked NDJSON read: an iterator of column chunks, each holding at most `chunkRows` records.
 * The file is read line by line into the shared column builders; `next` finalizes one chunk and
 * the builders are reset for the next, so the iterator holds one chunk plus the line buffers,
 * never the file.
 *
 * The iterator closes its stream at the end of the file and on [[close]]; a parse failure closes
 * it too, so a failed chunk read never leaks the file handle. After [[close]] the iterator refuses
 * further reads.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[io] final class NdjsonBatches private[io] (
    reader: BufferedReader,
    parser: NdjsonParser,
    plan: NdjsonSchema.Plan,
    chunkRows: Int,
) extends Iterator[Vector[WideInput]]
    with AutoCloseable:

  private var pending: Option[Vector[WideInput]] = None
  private var closed = false
  private var exhausted = false
  private var lineNo = 0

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
      reader.close()

  private def fill(): Unit =
    presentBuilders.foreach(_.reset())
    var rows = 0
    try
      var more = rows < chunkRows
      while more do
        val next = reader.readLine()
        if next == null then more = false
        else
          lineNo += 1
          if next.trim.nonEmpty then
            parser.parse(next, lineNo)
            rows += 1
            if rows == chunkRows then more = false
    catch
      case NonFatal(error) =>
        close()
        throw error
    if rows == 0 then
      exhausted = true
      close()
    else pending = Some(NdjsonReader.inputsOf(plan))

  private def presentBuilders: Array[ColumnBuilder] =
    plan.order.map { index =>
      plan.builders(index) match
        case Some(builder) => builder
        case None => throw new IllegalStateException("a projected column has no builder")
    }.toArray
