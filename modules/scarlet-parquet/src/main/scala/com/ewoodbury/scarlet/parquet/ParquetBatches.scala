package com.ewoodbury.scarlet.parquet

import com.ewoodbury.scarlet.core.{ColumnField, TablePredicate, WideInput}

/**
 * The chunked Parquet read: an iterator of column batches, one per row group, in file order. Each
 * batch holds the row group's projected columns; the iterator decodes group by group, so it holds
 * one group plus the file handle, never the whole file. It closes the file at the end of the file
 * and on [[close]], and a decode failure closes it too, so a failed batch read never leaks the
 * handle. At the end of the file [[hasNext]] keeps reporting false; after an explicit [[close]] it
 * refuses further reads.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class ParquetBatches private[parquet] (
    reader: ParquetFileReader,
    schema: Vector[ColumnField],
    indices: Vector[Int],
    predicate: Option[TablePredicate],
) extends Iterator[Vector[WideInput]]
    with AutoCloseable:

  private val schemaArray: Array[ColumnField] = schema.toArray
  private var pending: Option[Vector[WideInput]] = None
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
        batch
      case None => throw new NoSuchElementException("no more batches")

  def close(): Unit =
    if !closed then
      closed = true
      pending = None
      reader.close()

  private def fill(): Unit =
    while pending.isEmpty && !closed do
      if nextGroup >= reader.groupCount then
        exhausted = true
        close()
      else
        val group = nextGroup
        nextGroup += 1
        if kept(group) then
          val buffers =
            indices.map(index => ColumnBuffer.of(schemaArray(index), reader.leafOf(index)))
          try reader.readRowGroup(group, indices, buffers)
          catch
            case scala.util.control.NonFatal(error) =>
              // A malformed page can surface as a bounds or buffer error; still release the file.
              close()
              throw error
          pending = Some(buffers.map(_.input))

  private def kept(group: Int): Boolean = predicate match
    case None => true
    case Some(pushed) =>
      ParquetReader.PredicatePrune.mayMatch(pushed, schema, reader.statisticsOf(group))
end ParquetBatches
