package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.StringCountSum
import com.ewoodbury.scarlet.core.AggKind

import Executor.Columns
import RunColumns.interpretAt

/**
 * Count-sum after the child is published.
 *
 * String reads the batches the child already published, refuses a partition selector, and passes
 * the planner width, parallelism, and batch size. A null key is dropped. A null value is counted
 * and not added. The typed int, long, and int-long count-sums are the kindless group SQL writes
 * for `count(*), sum(v)`; [[CountSumByGroup]] runs them.
 */
private[execution] object CountSumColumns:

  def accepts(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Agg(PhysicalOp.Exchange(_), AggForm.StringCountSum, AggKind.CountSumString) =>
      true
    case _ => false

  def dispatch(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = op match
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
