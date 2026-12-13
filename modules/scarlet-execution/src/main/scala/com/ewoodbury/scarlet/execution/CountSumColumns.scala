package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{IntLongCountSum, LongCountSum, StringCountSum}
import com.ewoodbury.scarlet.core.{AggKind, Plan, Rel}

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
    case (
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.CountSumInt)), _),
          PhysicalOp.Agg(PhysicalOp.Exchange(_), AggForm.CountSum, _),
        ) =>
      true
    case (
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.CountSumLong)), _),
          PhysicalOp.Agg(PhysicalOp.Exchange(_), AggForm.LongCountSum, _),
        ) =>
      true
    case (
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.CountSumString)), _),
          PhysicalOp.Agg(PhysicalOp.Exchange(_), AggForm.StringCountSum, _),
        ) =>
      true
    case (
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.CountSumIntLong)), _),
          PhysicalOp.Agg(PhysicalOp.Exchange(_), AggForm.IntLongCountSum, _),
        ) =>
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
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.CountSumInt)), Vector(source)),
          PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountSum, _),
        ) =>
      CountSumArms.columns(source, child, selectedPartition, preserveAbsence, ordinals)
    case (
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.CountSumLong)), Vector(source)),
          PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.LongCountSum, _),
        ) =>
      published(source, child, selectedPartition, preserveAbsence, ordinals)(
        longPairsOf,
        LongCountSum.byKey,
        Columns.LongCountSums.apply,
      )
    case (
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.CountSumString)), Vector(source)),
          PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.StringCountSum, _),
        ) =>
      published(source, child, selectedPartition, preserveAbsence, ordinals)(
        StringPairWalk.batches,
        StringCountSum.byKey,
        Columns.StringCountSums.apply,
      )
    case (
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.CountSumIntLong)), Vector(source)),
          PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.IntLongCountSum, _),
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
