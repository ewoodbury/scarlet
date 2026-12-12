package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.IntLongSort
import com.ewoodbury.scarlet.core.{Plan, Rel, SortKind}

import ColumnarInterpreter.Columns

/**
 * Runs the int-long key sort and the int-long value sort on published batches.
 *
 * The child is already filtered or mapped. A null orders as zero and stays null. There is no
 * spill.
 */
private[execution] object IntLongSortColumns:

  def accepts(plan: Plan[_], op: PhysicalOp): Boolean =
    (plan, op) match
      case (
            Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntLongKey)), Vector(_)),
            PhysicalOp.Sort(_, SortForm.SortByIntLongKey),
          ) =>
        true
      case (
            Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntLongValueDesc)), Vector(_)),
            PhysicalOp.Sort(_, SortForm.SortByIntLongValueDesc),
          ) =>
        true
      case _ => false

  def dispatch(plan: Plan[_], op: PhysicalOp, ordinals: Set[Int]): Columns =
    val (source, child) = (plan, op) match
      case (
            Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntLongKey)), Vector(source)),
            PhysicalOp.Sort(child, SortForm.SortByIntLongKey),
          ) =>
        (source, child)
      case (
            Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntLongValueDesc)), Vector(source)),
            PhysicalOp.Sort(child, SortForm.SortByIntLongValueDesc),
          ) =>
        (source, child)
      case _ =>
        throw new IllegalStateException("int-long sort expected its own plan")
    val batches = ColumnarInterpreter.pairsOf(
      ColumnarInterpreter.interpretAt(
        source,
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
