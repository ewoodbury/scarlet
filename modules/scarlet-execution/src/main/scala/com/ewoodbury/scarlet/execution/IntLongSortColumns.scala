package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.IntLongSort

import ColumnarInterpreter.Columns

/**
 * Runs the int-long key sort and the int-long value sort on published batches.
 *
 * The child is already filtered or mapped. A null orders as zero and stays null. There is no
 * spill.
 */
private[execution] object IntLongSortColumns:

  def accepts(op: PhysicalOp): Boolean =
    op match
      case PhysicalOp.Sort(_, SortForm.SortByIntLongKey) =>
        true
      case PhysicalOp.Sort(_, SortForm.SortByIntLongValueDesc) =>
        true
      case _ => false

  def dispatch(op: PhysicalOp, ordinals: Set[Int]): Columns =
    val child = op match
      case PhysicalOp.Sort(child, SortForm.SortByIntLongKey | SortForm.SortByIntLongValueDesc) =>
        child
      case _ =>
        throw new IllegalStateException("int-long sort expected its own plan")
    val batches = ColumnarInterpreter.pairsOf(
      ColumnarInterpreter.interpretAt(
        child,
        selectedPartition = None,
        preserveAbsence = true,
        ordinals,
      ),
    )
    val sorted = op match
      case PhysicalOp.Sort(_, SortForm.SortByIntLongKey) =>
        IntLongSort.byKey(batches, ColumnarPlanner.shuffleWidth)
      case _ =>
        IntLongSort.byValueDesc(batches, ColumnarPlanner.shuffleWidth)
    Columns.Pairs(sorted)
