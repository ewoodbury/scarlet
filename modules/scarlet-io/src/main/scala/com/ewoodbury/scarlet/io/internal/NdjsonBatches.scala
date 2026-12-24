package com.ewoodbury.scarlet.io.internal

import java.io.BufferedReader

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.io.NdjsonReader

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
) extends ChunkedBatches:

  private var lineNo = 0

  protected def closeSource(): Unit = reader.close()

  protected def fill(): Unit =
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
    publish(rows)(NdjsonReader.inputsOf(plan))

  private def presentBuilders: Array[ColumnBuilder] =
    plan.order.map { index =>
      plan.builders(index) match
        case Some(builder) => builder
        case None => throw new IllegalStateException("a projected column has no builder")
    }.toArray
