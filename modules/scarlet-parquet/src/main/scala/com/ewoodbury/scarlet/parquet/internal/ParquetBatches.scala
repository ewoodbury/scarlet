package com.ewoodbury.scarlet.parquet.internal

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The sequential chunked Parquet read: an iterator of column batches, one per row group, in the
 * order of the files. Each batch holds the row group's projected columns; the iterator decodes
 * group by group, so it holds one group plus the file handle, never the whole file. It closes the
 * file at the end of the file and on [[close]], and a decode failure closes it too, so a failed
 * batch read never leaks the handle. At the end of the file [[hasNext]] keeps reporting false;
 * after an explicit [[close]] it refuses further reads. Files with more than one row group on a
 * multi-worker query are read by [[ParallelParquetBatches]] instead.
 *
 * When a [[TablePredicate]] hint is present on a row group that survives statistics pruning, the
 * predicate columns are decoded first and evaluated row by row. A group with no surviving rows
 * decodes no payload column at all; otherwise the remaining projected columns are decoded and
 * compacted to the surviving rows before the batch is emitted. A row the predicate cannot decide
 * (or whose column is not in the schema) is kept, so the hint never drops a row the residual
 * filter would keep. When `maxInputRows` is set, the scan stays a full read so the engine counts
 * every leaf row exactly as a full scan does.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class ParquetBatches private[parquet] (
    scan: ParquetScan,
    onDecode: (Int, Int) => Unit,
    schema: Vector[ColumnField],
    indices: Vector[Int],
    predicate: Option[TablePredicate],
    bloom: Option[ScanBloom] = None,
    bloomColumn: Option[String] = None,
    compares: Vector[ScanColumnCompare] = Vector.empty,
) extends Iterator[Vector[WideInput]]
    with AutoCloseable:

  private val groups = scan.reader(onDecode)
  private var pending: Option[Vector[WideInput]] = None
  // What `pending` takes.
  private val waiting = new Reservation(MemoryScope.current)
  private var nextGroup = 0
  private var closed = false
  private var exhausted = false

  def hasNext: Boolean =
    if closed && !exhausted then throw new IllegalStateException("the batch iterator is closed")
    if pending.isEmpty then fill()
    pending.isDefined

  def next(): Vector[WideInput] =
    if !hasNext then throw new NoSuchElementException("no more batches")
    pending match
      case Some(batch) =>
        pending = None
        waiting.close()
        batch
      case None => throw new NoSuchElementException("no more batches")

  def close(): Unit =
    if !closed then
      closed = true
      pending = None
      waiting.close()
      groups.close()
      scan.close()

  private def fill(): Unit =
    while pending.isEmpty && !closed do
      if nextGroup >= scan.groupCount then
        exhausted = true
        close()
      else
        val group = nextGroup
        nextGroup += 1
        try
          val reader = groups.of(group)
          ParquetGroupDecode
            .batchFor(
              reader,
              group - groups.first,
              schema,
              indices,
              predicate,
              bloom,
              bloomColumn,
              compares,
            )
            .foreach { found =>
              waiting.set(WideArrays.bytes(found))
              pending = Some(found)
            }
        catch
          case NonFatal(error) =>
            // A malformed page can surface as a bounds or buffer error; still release the file.
            close()
            throw error
