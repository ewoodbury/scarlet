package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideWindow}
import com.ewoodbury.scarlet.core.*

/**
 * Ranking window of already-encoded column batches, then one partition, matching [[WideRun]].
 *
 * This does not spill and does not use [[com.ewoodbury.scarlet.execution.ShuffleService]].
 */
private[execution] object ColumnWindow:

  def rank(
      parts: Seq[Partition[_]],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = schemaOf(parts)
    val _ = query
    val batch = WideWindow.rank(batchesOrEmpty(parts, fields), partitions, keys, calls, frame)
    val out = fields ++ calls.map(call => WindowFn.fieldOf(call, fields))
    Seq(Partition(Seq(WideColumnExchange.ColumnSlice(out, batch))))

  private def schemaOf(parts: Seq[Partition[_]]): Vector[ColumnField] =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(_.fields)
      .find(_.nonEmpty)
      .getOrElse(throw new IllegalStateException("wide window has no schema"))

  private def batchesOrEmpty(
      parts: Seq[Partition[_]],
      fields: Vector[ColumnField],
  ): Seq[ColumnBatch] =
    val batches = parts.iterator.flatMap(WideColumnExchange.slicesOf).map(_.batch).toVector
    if batches.isEmpty then Seq(WideBatch.encode(WidePack.toColumns(Vector.empty, fields)))
    else batches
