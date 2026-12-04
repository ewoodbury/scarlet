package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideUnique}

import com.ewoodbury.scarlet.core.*

/**
 * First-seen distinct of already-encoded column batches, then one partition, matching [[WideRun]].
 *
 * Nulls in a column compare equal. A later duplicate is dropped. This does not spill.
 */
private[execution] object ColumnDistinct:

  def run(
      parts: Seq[Partition[_]],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = schemaOf(parts)
    val batches = batchesOf(parts)
    val input = if batches.isEmpty then Seq(emptyBatch(fields)) else batches
    val _ = query
    Seq(Partition(Seq(WideColumnExchange.ColumnSlice(fields, WideUnique(input)))))

  private def schemaOf(parts: Seq[Partition[_]]): Vector[ColumnField] =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(_.fields)
      .find(_.nonEmpty)
      .getOrElse(throw new IllegalStateException("wide distinct child has no schema"))

  private def batchesOf(parts: Seq[Partition[_]]): Seq[ColumnBatch] =
    parts.iterator.flatMap(WideColumnExchange.slicesOf).map(_.batch).toVector

  private def emptyBatch(fields: Vector[ColumnField]): ColumnBatch =
    WideBatch.encode(WidePack.toColumns(Vector.empty, fields))
