package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.WideUnique
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * INTERSECT or EXCEPT of already-encoded column batches, then one partition.
 *
 * Nulls in a column compare equal. Distinct INTERSECT keeps first-seen left rows that appear on
 * the right. Distinct EXCEPT keeps first-seen left rows that do not. `all` keeps or subtracts
 * copies by multiplicity. Rows that do not fit in memory go through files when spilling is on, and
 * then come in no order.
 */
private[execution] object ColumnSetOp:

  def intersect(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      all: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(left, right, present = true, all, query)

  def except(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      all: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(left, right, present = false, all, query)

  private def run(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      present: Boolean,
      all: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields =
      ColumnSlices.fieldsOption(left).orElse(ColumnSlices.fieldsOption(right)).getOrElse {
        throw new IllegalStateException("wide set op has no schema")
      }
    val leftInput = ColumnSlices.batchesOrEmpty(left, fields)
    val rightInput = ColumnSlices.batchesOrEmpty(right, fields)
    val totalRows =
      leftInput.iterator.map(_.length.toLong).sum + rightInput.iterator.map(_.length.toLong).sum
    val estimate = WideOrderSpill.retainedBytes(
      math.min(totalRows, Int.MaxValue.toLong).toInt,
      fields.size,
    )
    SpilledRows.orSpill(estimate, query) {
      val batch =
        if present then WideUnique.intersect(leftInput, rightInput, all)
        else WideUnique.except(leftInput, rightInput, all)
      ColumnSlices.one(fields, batch)
    } {
      val rows = BagSpill.counted(leftInput.toVector, rightInput.toVector, fields.size, query) {
        (left, right) =>
          val kept = if present then math.min(left, right) else math.max(left - right, 0L)
          if all then kept
          else if left > 0L && (right > 0L) == present then 1L
          else 0L
      }
      ColumnGroup.spread(rows, fields, query)
    }
