package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, WideBatch}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * Reads staged column slices for sort, distinct, window, set-op, and join.
 *
 * One walk of the partitions, one empty batch, and one single-partition result. The operators keep
 * their own missing-schema message.
 */
private[execution] object ColumnSlices:

  def fields(parts: Seq[Partition[?]], missing: String): Vector[ColumnField] =
    fieldsOption(parts).getOrElse(throw new IllegalStateException(missing))

  def fieldsOption(parts: Seq[Partition[?]]): Option[Vector[ColumnField]] =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(_.fields)
      .find(_.nonEmpty)

  def batches(parts: Seq[Partition[?]]): Seq[ColumnBatch] =
    parts.iterator.flatMap(WideColumnExchange.slicesOf).map(_.batch).toVector

  def batchesOrEmpty(parts: Seq[Partition[?]], schema: Vector[ColumnField]): Seq[ColumnBatch] =
    val found = batches(parts)
    if found.isEmpty then Seq(empty(schema)) else found

  def empty(schema: Vector[ColumnField]): ColumnBatch =
    WideBatch.encode(WidePack.toColumns(Vector.empty, schema))

  def slice(
      schema: Vector[ColumnField],
      batch: ColumnBatch,
  ): Partition[WideColumnExchange.ColumnSlice] =
    Partition(Seq(WideColumnExchange.ColumnSlice(schema, batch)))

  def one(
      schema: Vector[ColumnField],
      batch: ColumnBatch,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    Seq(slice(schema, batch))
