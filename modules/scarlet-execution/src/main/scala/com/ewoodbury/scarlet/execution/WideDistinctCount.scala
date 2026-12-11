package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.WideDistinct
import com.ewoodbury.scarlet.core.{ColumnKind, Plan, WideRow}

/**
 * Exact distinct count of one int, long, or string column.
 *
 * Nulls are skipped. An empty string counts. A plan that does not lower, or a column that is not
 * an int, a long, or a string, returns [[None]] so the action reruns on rows.
 */
private[execution] object WideDistinctCount:

  def count(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Long] =
    lowered(plan, ordinal, query).map { (op, kind) =>
      // A distinct count does not need the distinct rows: count the child column directly.
      // The child batches are the same values the distinct kernel would read.
      val input = op match
        case PhysicalOp.WideDistinct(child) => child
        case other => other
      WideDistinct.count(Executor.batches(input, query), ordinal, kind)
    }

  private def lowered(
      plan: Plan[WideRow],
      ordinal: Int,
      query: QueryContext,
  ): Option[(PhysicalOp, ColumnKind)] =
    if (!query.conf.columnarExecution) then None
    else
      ColumnarPlanner.lower(plan, query).flatMap { op =>
        if (op.kind eq PhysicalOp.Kind.Columns) then
          WideLowering.fieldsOf(op).flatMap { fields =>
            if (ordinal >= 0 && ordinal < fields.size) then
              fields(ordinal).kind match
                case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 =>
                  Some((op, fields(ordinal).kind))
                case _ => None
            else None
          }
        else None
      }
