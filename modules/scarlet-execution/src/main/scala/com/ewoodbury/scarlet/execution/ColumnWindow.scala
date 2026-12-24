package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.WideWindow
import com.ewoodbury.scarlet.core.internal.{Partition, SortKey, WindowCall, WindowFn, WindowFrame}

/**
 * Ranking window of already-encoded column batches, then one partition.
 *
 * This does not spill and does not use [[com.ewoodbury.scarlet.execution.ShuffleService]].
 */
private[execution] object ColumnWindow:

  def rank(
      parts: Seq[Partition[?]],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = ColumnSlices.fields(parts, "wide window has no schema")
    val batch =
      WideWindow.rank(ColumnSlices.batchesOrEmpty(parts, fields), partitions, keys, calls, frame)
    val out = fields ++ calls.map(call => WindowFn.fieldOf(call, fields))
    ColumnSlices.one(out, batch)
