package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/** Column constructors and the input accessor. Not part of [[Column]] or `Column$`. */
private[scarlet] object ColumnPlans:
  extension (column: Column) def input: WideInput = ColumnHandles.input(column)

  /** A column of `cells` of `field`'s kind. A null cell is absent; any other kind refuses. */
  def ofCells(field: ColumnField, cells: Vector[Cell]): Column =
    ColumnHandles.make(WideInput.ofCells(field, cells))

  /**
   * The public view of an internal column iterator. Callers see [[Column]] values. The raw
   * iterator is closed with this one.
   */
  def batches(
      raw: Iterator[Vector[WideInput]] & AutoCloseable,
  ): Iterator[Vector[Column]] & AutoCloseable =
    new BatchIterator(raw)

  private final class BatchIterator(raw: Iterator[Vector[WideInput]] & AutoCloseable)
      extends Iterator[Vector[Column]]
      with AutoCloseable:
    def hasNext: Boolean = raw.hasNext
    def next(): Vector[Column] = raw.next().map(input => ColumnHandles.make(input))
    def close(): Unit = raw.close()
