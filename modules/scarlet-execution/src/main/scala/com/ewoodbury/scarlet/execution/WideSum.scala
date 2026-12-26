package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.ColumnReduce
import com.ewoodbury.scarlet.core.internal.Plan
import com.ewoodbury.scarlet.core.{ColumnKind, Row}

/**
 * Sum of one long column of a wide row.
 *
 * Null slots are skipped. The total wraps. The add is [[ColumnReduce.sumInt64]], the same kernel a
 * finished long column already uses. A plan that does not lower, or a column that is not a long,
 * returns [[None]] so the action reruns on rows.
 */
private[execution] object WideSum:

  def longColumn(plan: Plan[Row], ordinal: Int, query: QueryContext): Option[Long] =
    WideLowering.loweredColumn(plan, ordinal, query).flatMap { (op, kind) =>
      kind match
        case ColumnKind.Int64 =>
          Executor
            .sumLong(op, ordinal, query)
            .orElse(Some(ColumnReduce.sumInt64(Executor.batches(op, query).toVector, ordinal)))
        case ColumnKind.Int32 =>
          Some(
            Executor
              .batches(op, query)
              .toVector
              .foldLeft(0L)((total, batch) => total + ColumnReduce.sumInt32At(batch, ordinal)),
          )
        case _ => None
    }
