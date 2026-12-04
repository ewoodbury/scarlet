package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.WideUnique
import com.ewoodbury.scarlet.core.*

/**
 * First-seen distinct of already-encoded column batches, then one partition, matching [[WideRun]].
 *
 * Nulls in a column compare equal. A later duplicate is dropped. This does not spill.
 */
private[execution] object ColumnDistinct:

  def run(parts: Seq[Partition[_]]): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = ColumnSlices.fields(parts, "wide distinct child has no schema")
    val input = ColumnSlices.batchesOrEmpty(parts, fields)
    ColumnSlices.one(fields, WideUnique(input))
