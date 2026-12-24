package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.ColumnReduce
import com.ewoodbury.scarlet.core.internal.Plan
import com.ewoodbury.scarlet.execution.schema.KernelChoice

/**
 * Scalar count of a finished plan.
 *
 * An int shuffle-hash inner join does not write the match columns. Owned int pairs multiply
 * per-key counts. Any other int shuffle-hash join sums chain lengths. An int-key distinct over an
 * int-pair filter stack counts [[DistinctKeyCount]] groups and does not publish those keys. Every
 * other plan is interpreted, and the count is the lengths of the batches it publishes.
 */
private[execution] object MatchCount:

  def of(plan: Plan[?], op: PhysicalOp, query: QueryContext): Long =
    joinMatches(plan, op).orElse(DistinctKeyCount.of(op, query)).getOrElse(published(op))

  private def joinMatches(plan: Plan[?], op: PhysicalOp): Option[Long] =
    (plan, op) match
      case (
            AsJoin(_, _, _),
            PhysicalOp.TypedJoin(
              PhysicalOp.Exchange(leftOp),
              PhysicalOp.Exchange(rightOp),
              KernelChoice.HashJoin,
              _,
              hint,
            ),
          ) if PlanJoin.acceptsShuffleHash(hint) =>
        Some(
          RunJoin.count(
            leftOp,
            rightOp,
            None,
            op.requestsTripleAbsence,
            ColumnUse.ordinals(op),
          ),
        )
      case _ =>
        None

  private def published(op: PhysicalOp): Long =
    ColumnReduce.count(
      RunNarrow.batchesOf(RunColumns.interpret(op)),
    )
