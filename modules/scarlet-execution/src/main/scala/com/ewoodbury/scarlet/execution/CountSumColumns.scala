package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{IntLongCountSum, LongCountSum, StringCountSum}
import com.ewoodbury.scarlet.core.Plan

import ColumnarInterpreter.{Columns, interpretAt, longPairsOf, pairsOf}

/**
 * Count-sum after the child is published.
 *
 * The int path stays in [[CountSumArms]], including the owned fold. Long, string, and int-long
 * read the batches the child already published, refuse a partition selector, and pass the planner
 * width, parallelism, and batch size. A null key is dropped. A null value is counted and not
 * added.
 */
private[execution] object CountSumColumns:

  def accepts(plan: Plan[_], op: PhysicalOp): Boolean = (plan, op) match
    case (Plan.CountSumByKeyOp(_), PhysicalOp.CountSum(PhysicalOp.Exchange(_))) => true
    case (Plan.CountSumByLongKeyOp(_), PhysicalOp.LongCountSum(PhysicalOp.Exchange(_))) => true
    case (Plan.CountSumByStringKeyOp(_), PhysicalOp.StringCountSum(PhysicalOp.Exchange(_))) =>
      true
    case (Plan.CountSumByIntLongKeyOp(_), PhysicalOp.IntLongCountSum(PhysicalOp.Exchange(_))) =>
      true
    case _ => false

  def dispatch(
      plan: Plan[_],
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = (plan, op) match
    case (
          Plan.CountSumByKeyOp(source),
          PhysicalOp.CountSum(PhysicalOp.Exchange(child)),
        ) =>
      CountSumArms.columns(source, child, selectedPartition, preserveAbsence, ordinals)
    case (
          Plan.CountSumByLongKeyOp(source),
          PhysicalOp.LongCountSum(PhysicalOp.Exchange(child)),
        ) =>
      published(source, child, selectedPartition, preserveAbsence, ordinals)(
        longPairsOf,
        LongCountSum.byKey,
        Columns.LongCountSums.apply,
      )
    case (
          Plan.CountSumByStringKeyOp(source),
          PhysicalOp.StringCountSum(PhysicalOp.Exchange(child)),
        ) =>
      published(source, child, selectedPartition, preserveAbsence, ordinals)(
        StringPairWalk.batches,
        StringCountSum.byKey,
        Columns.StringCountSums.apply,
      )
    case (
          Plan.CountSumByIntLongKeyOp(source),
          PhysicalOp.IntLongCountSum(PhysicalOp.Exchange(child)),
        ) =>
      published(source, child, selectedPartition, preserveAbsence, ordinals)(
        pairsOf,
        IntLongCountSum.byKey,
        Columns.CountSums.apply,
      )
    case _ =>
      throw new IllegalStateException("count-sum dispatch expected a count-sum aggregate")

  private def published[B](
      source: Plan[_],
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
        read(interpretAt(source, child, selectedPartition, preserveAbsence, ordinals)),
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
      ),
    )
