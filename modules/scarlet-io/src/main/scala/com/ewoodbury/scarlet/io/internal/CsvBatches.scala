package com.ewoodbury.scarlet.io.internal

import scala.annotation.tailrec
import scala.util.control.NonFatal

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
private[io] final class CsvBatches private[io] (
    scanner: CsvScanner,
    builders: Array[ColumnBuilder],
    chunkRows: Int,
) extends ChunkedBatches:

  protected def closeSource(): Unit = scanner.close()

  protected def fill(): Unit =
    builders.foreach(_.reset())
    @tailrec def readRows(count: Int): Int =
      if count < chunkRows && scanner.readRecord() then readRows(count + 1) else count
    val rows =
      try readRows(0)
      catch
        case NonFatal(error) =>
          close()
          throw error
    publish(rows)(builders.map(_.input).toVector)
