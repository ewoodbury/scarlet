package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.WideUnique
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * INTERSECT or EXCEPT of already-encoded column batches, then one partition.
 *
 * Nulls in a column compare equal. Distinct INTERSECT keeps first-seen left rows that appear on
 * the right. Distinct EXCEPT keeps first-seen left rows that do not. `all` keeps or subtracts
 * copies by multiplicity. This does not spill.
 */
private[execution] object ColumnSetOp:

  def intersect(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      all: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(left, right, present = true, all)

  def except(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      all: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(left, right, present = false, all)

  private def run(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      present: Boolean,
      all: Boolean,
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
    val batch = PhysicalPlanner.activeQueryContext.memory.withReservation(estimate) {
      if present then WideUnique.intersect(leftInput, rightInput, all)
      else WideUnique.except(leftInput, rightInput, all)
    }
    ColumnSlices.one(fields, batch)
