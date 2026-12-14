package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.IntExtremum
import com.ewoodbury.scarlet.core.AggKind

import Executor.Columns
import RunColumns.interpretAt
import RunNarrow.pairsOf

/**
 * Int min or max after the child is published.
 *
 * A null key is dropped. A null value is skipped. A key whose values are all null emits no row.
 * Partial mins or maxes are exchanged and aggregated again, because the hash table does not merge
 * those measures itself.
 */
private[execution] object ExtremumColumns:

  def accepts(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Agg(PhysicalOp.Exchange(_), AggForm.IntExtremum(_), AggKind.Extremum(_)) =>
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
          AggForm.IntExtremum(minimum),
          AggKind.Extremum(_),
        ) =>
      require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
      Columns.Pairs(
        IntExtremum.byKey(
          pairsOf(interpretAt(child, selectedPartition, preserveAbsence, ordinals)),
          minimum,
          PhysicalPlanner.shuffleWidth,
          PhysicalPlanner.parallelism,
        ),
      )
    case _ =>
      throw new IllegalStateException("extremum dispatch expected an int extremum")
