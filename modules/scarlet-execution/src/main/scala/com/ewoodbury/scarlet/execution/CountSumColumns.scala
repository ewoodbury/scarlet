package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{IntLongCountSum, LongCountSum, StringCountSum}
import com.ewoodbury.scarlet.core.AggKind

import Executor.Columns
import RunColumns.interpretAt
import RunNarrow.{longPairsOf, pairsOf}

/**
 * Count-sum after the child is published.
 *
 * The int path stays in [[RunAggregate]], including the owned fold. Long, string, and int-long
 * read the batches the child already published, refuse a partition selector, and pass the planner
 * width, parallelism, and batch size. A null key is dropped. A null value is counted and not
 * added.
 */
private[execution] object CountSumColumns:

  def accepts(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Agg(PhysicalOp.Exchange(_), AggForm.CountSum, AggKind.CountSumInt) =>
      true
    case PhysicalOp.Agg(PhysicalOp.Exchange(_), AggForm.LongCountSum, AggKind.CountSumLong) =>
      true
    case PhysicalOp.Agg(PhysicalOp.Exchange(_), AggForm.StringCountSum, AggKind.CountSumString) =>
      true
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(_),
          AggForm.IntLongCountSum,
          AggKind.CountSumIntLong,
        ) =>
      true
    case _ => false

  def dispatch(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = op match
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountSum, AggKind.CountSumInt) =>
      RunAggregate.countSumColumns(child, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.LongCountSum, AggKind.CountSumLong) =>
      published(child, selectedPartition, preserveAbsence, ordinals)(
        longPairsOf,
        LongCountSum.byKey,
        Columns.LongCountSums.apply,
      )
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.StringCountSum,
          AggKind.CountSumString,
        ) =>
      published(child, selectedPartition, preserveAbsence, ordinals)(
        StringPairWalk.batches,
        StringCountSum.byKey,
        Columns.StringCountSums.apply,
      )
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.IntLongCountSum,
          AggKind.CountSumIntLong,
        ) =>
      published(child, selectedPartition, preserveAbsence, ordinals)(
        pairsOf,
        IntLongCountSum.byKey,
        Columns.CountSums.apply,
      )
    case _ =>
      throw new IllegalStateException("count-sum dispatch expected a count-sum aggregate")

  private def published[B](
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  )(
      read: Columns => B,
      kernel: (B, Int, Int, Int) => B,
      wrap: B => Columns,
  ): Columns =
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    wrap(
      kernel(
        read(interpretAt(child, selectedPartition, preserveAbsence, ordinals)),
        PhysicalPlanner.shuffleWidth,
        PhysicalPlanner.parallelism,
        PhysicalPlanner.batchSize,
      ),
    )
