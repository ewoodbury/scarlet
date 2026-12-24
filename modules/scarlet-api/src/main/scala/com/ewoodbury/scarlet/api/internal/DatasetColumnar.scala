package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Partition, WideColumns}

/**
 * Converts executed wide-row partitions to public columnar batches. A partition that already holds
 * [[WideColumns]] is viewed without copying; a row-fallback partition is packed into columns while
 * preserving row order and schema.
 */
private[scarlet] object DatasetColumnar:

  def batches[A](
      partitions: Seq[Partition[A]],
      schema: Vector[ColumnField],
      ev: A =:= Row,
  ): Vector[ColumnarBatch] =
    partitions.iterator.map { partition =>
      partition.data match
        case columns: WideColumns => ColumnarBatch.fromColumns(columns)
        case other =>
          val rows = other.iterator.map(row => ev(row)).toVector
          ColumnarBatch.fromRows(rows, schema)
    }.toVector
