package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.WideUnique
import com.ewoodbury.scarlet.core.*

/**
 * INTERSECT or EXCEPT of already-encoded column batches, then one partition, matching [[WideRun]].
 *
 * Nulls in a column compare equal. Distinct INTERSECT keeps first-seen left rows that appear on
 * the right. Distinct EXCEPT keeps first-seen left rows that do not. `all` keeps or subtracts
 * copies by multiplicity. This does not spill.
 */
private[execution] object ColumnSetOp:

  def intersect(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      all: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(left, right, present = true, all)

  def except(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      all: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    run(left, right, present = false, all)

  private def run(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      present: Boolean,
      all: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields =
      ColumnSlices.fieldsOption(left).orElse(ColumnSlices.fieldsOption(right)).getOrElse {
        throw new IllegalStateException("wide set op has no schema")
      }
    val leftInput = ColumnSlices.batchesOrEmpty(left, fields)
    val rightInput = ColumnSlices.batchesOrEmpty(right, fields)
    val batch =
      if present then WideUnique.intersect(leftInput, rightInput, all)
      else WideUnique.except(leftInput, rightInput, all)
    ColumnSlices.one(fields, batch)
