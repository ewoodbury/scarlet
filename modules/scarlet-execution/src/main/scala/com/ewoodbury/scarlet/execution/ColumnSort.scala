package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideOrder}
import com.ewoodbury.scarlet.core.*

/**
 * Sorts already-encoded column batches with the existing [[WideOrder]] kernel and
 * [[WideRunSpill]], then emits one partition, matching [[WideRun]].
 *
 * The user-visible partition count stays one; this does not change that parity pin. Because the
 * result is one partition, a range shuffle and a per-range sort would only copy the same rows
 * again. This path therefore sorts the input batches once, the same way [[WideRun]] does. A null
 * key still orders after every present value.
 */
private[execution] object ColumnSort:

  def run(
      parts: Seq[Partition[_]],
      ordinal: Int,
      descending: Boolean,
      second: Option[Int],
      secondDescending: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = schemaOf(parts)
    val batches = batchesOf(parts)
    val input = if batches.isEmpty then Seq(emptyBatch(fields)) else batches
    val tables = input.map(batch => (fields, batch))
    val batch = WideRunSpill.sort(
      tables,
      fields,
      ordinal,
      descending,
      second,
      secondDescending,
      query,
    ) {
      WideOrder.sort(input, ordinal, descending, second, secondDescending)
    }
    Seq(Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch))))

  private def schemaOf(parts: Seq[Partition[_]]): Vector[ColumnField] =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(_.fields)
      .find(_.nonEmpty)
      .getOrElse(throw new IllegalStateException("wide sort child has no schema"))

  private def batchesOf(parts: Seq[Partition[_]]): Seq[ColumnBatch] =
    parts.iterator.flatMap(WideColumnExchange.slicesOf).map(_.batch).toVector

  private def emptyBatch(fields: Vector[ColumnField]): ColumnBatch =
    WideBatch.encode(WidePack.toColumns(Vector.empty, fields))
