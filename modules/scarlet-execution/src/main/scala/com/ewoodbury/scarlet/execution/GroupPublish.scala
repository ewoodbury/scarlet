package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.ColumnBatch
import com.ewoodbury.scarlet.core.ColumnField

/**
 * The publish-and-split shell shared by the typed group routes: hash-split the trimmed kernel
 * output by its key column, then pad the buckets to the shuffle width with the route's empty
 * batch. An empty trimmed batch skips the split; `padded` fills every bucket with `empty`.
 */
private[execution] object GroupPublish:

  def publish(
      trimmed: ColumnBatch,
      fields: Vector[ColumnField],
      width: Int,
      workers: Int,
      empty: ColumnBatch,
  ): Vector[ColumnBatch] =
    val split =
      if trimmed.length == 0 then Vector.empty[ColumnBatch]
      else ColumnGroup.splitByKey(Vector(trimmed), fields, 0, width, workers)
    ColumnGroup.padded(split, width, empty)
