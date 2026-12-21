package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.WideDistinct
import com.ewoodbury.scarlet.core.{ColumnKind, Plan, Row}

/**
 * Exact distinct count of one int, long, or string column.
 *
 * Nulls are skipped. An empty string counts. A plan that does not lower, or a column that is not
 * an int, a long, or a string, returns [[None]] so the action reruns on rows.
 */
private[execution] object WideDistinctCount:

  def count(plan: Plan[Row], ordinal: Int, query: QueryContext): Option[Long] =
    WideLowering.loweredColumn(plan, ordinal, query).flatMap { (op, kind) =>
      kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
          Some(WideDistinct.count(Executor.batches(op, query), ordinal, kind))
        case _ => None
    }
