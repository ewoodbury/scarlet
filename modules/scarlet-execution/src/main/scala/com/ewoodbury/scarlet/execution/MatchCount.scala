package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.ColumnReduce
import com.ewoodbury.scarlet.core.Plan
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

  def of(plan: Plan[_], op: PhysicalOp): Long =
    joinMatches(plan, op).orElse(DistinctKeyCount.of(plan, op)).getOrElse(published(plan, op))

  private def joinMatches(plan: Plan[_], op: PhysicalOp): Option[Long] =
    (plan, op) match
      case (
            AsJoin(left, right, strategy),
            PhysicalOp.TypedJoin(
              PhysicalOp.Exchange(leftOp),
              PhysicalOp.Exchange(rightOp),
              KernelChoice.HashJoin,
              _,
              _,
            ),
          ) if JoinLowering.acceptsShuffleHash(strategy) =>
        Some(
          JoinArms.count(
            left,
            right,
            leftOp,
            rightOp,
            None,
            op.requestsTripleAbsence,
            ColumnUse.ordinals(op),
          ),
        )
      case _ =>
        None

  private def published(plan: Plan[_], op: PhysicalOp): Long =
    ColumnReduce.count(
      ColumnarInterpreter.batchesOf(ColumnarInterpreter.interpret(plan, op)),
    )
