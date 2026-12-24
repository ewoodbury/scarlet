package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.WideUnique
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * First-seen distinct of already-encoded column batches, then one partition.
 *
 * Nulls in a column compare equal. A later duplicate is dropped. This does not spill.
 */
private[execution] object ColumnDistinct:

  def run(parts: Seq[Partition[?]]): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    // An empty cursor publishes no partition, so there is no schema to copy. Distinct of nothing
    // is nothing; a child that did publish its schema still takes the first-seen path.
    ColumnSlices.fieldsOption(parts) match
      case None => Seq.empty[Partition[WideColumnExchange.ColumnSlice]]
      case Some(fields) =>
        val input = ColumnSlices.batchesOrEmpty(parts, fields)
        ColumnSlices.one(fields, WideUnique(input))
