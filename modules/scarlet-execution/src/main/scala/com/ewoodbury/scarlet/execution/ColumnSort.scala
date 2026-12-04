package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.WideOrder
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
      keys: Vector[SortKey],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = ColumnSlices.fields(parts, "wide sort child has no schema")
    val input = ColumnSlices.batchesOrEmpty(parts, fields)
    val tables = input.map(batch => (fields, batch))
    val batch = WideRunSpill.sort(
      tables,
      fields,
      keys,
      query,
    ) {
      WideOrder.sort(input, keys)
    }
    ColumnSlices.one(fields, batch)
