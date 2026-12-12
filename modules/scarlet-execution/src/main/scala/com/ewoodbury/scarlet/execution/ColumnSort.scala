package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.WideOrder
import com.ewoodbury.scarlet.core.*

/**
 * Sorts already-encoded column batches with the existing [[WideOrder]] kernel and [[ColumnSpill]],
 * then emits one partition.
 *
 * The user-visible partition count stays one; this does not change that parity pin. Because the
 * result is one partition, a range shuffle and a per-range sort would only copy the same rows
 * again. This path therefore sorts the input batches once. A null key still orders after every
 * present value.
 */
private[execution] object ColumnSort:

  def run(
      parts: Seq[Partition[_]],
      keys: Vector[SortKey],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = ColumnSlices.fields(parts, "wide sort child has no schema")
    val input = ColumnSlices.batchesOrEmpty(parts, fields)
    val tables = input.map(batch => (fields, batch))
    val workers = math.max(query.conf.threadPoolSize, 1)
    val batch = ColumnSpill.sort(
      tables,
      fields,
      keys,
      query,
    ) {
      WideOrder.sort(input, keys, workers)
    }
    ColumnSlices.one(fields, batch)

  /**
   * The first `count` rows of [[run]]. The kept rows are small, so only the key columns are
   * reserved. When the count covers every row, or even the keys would spill, this is [[run]], so
   * the full sort keeps its spill.
   */
  def top(
      parts: Seq[Partition[_]],
      keys: Vector[SortKey],
      count: Int,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = ColumnSlices.fields(parts, "wide sort child has no schema")
    val input = ColumnSlices.batchesOrEmpty(parts, fields)
    val rows = input.iterator.map(_.length.toLong).sum
    val estimate = rows * 9L * keys.size
    if rows <= count || query.memory.shouldSpill(estimate) then run(parts, keys, query)
    else
      val workers = math.max(query.conf.threadPoolSize, 1)
      val batch = query.memory.withReservation(estimate) {
        WideOrder.top(input, keys, count, workers)
      }
      ColumnSlices.one(fields, batch)
