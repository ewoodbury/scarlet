package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.WideDistinct
import com.ewoodbury.scarlet.core.internal.Plan
import com.ewoodbury.scarlet.core.{ColumnKind, Row}

/**
 * Exact distinct count of one int, long, string, date, timestamp, time, binary, or uuid column.
 *
 * Nulls are skipped. An empty string counts. A plan that does not lower, or a column of an
 * unsupported kind, returns [[None]] so the action reruns on rows.
 */
private[execution] object WideDistinctCount:

  def count(plan: Plan[Row], ordinal: Int, query: QueryContext): Option[Long] =
    WideLowering.loweredColumn(plan, ordinal, query).flatMap { (op, kind) =>
      kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
          val batches = Executor.batches(op, query)
          val rows = batches.iterator.map(_.length.toLong).sum
          val width = batches.headOption.map(_.columns.length).getOrElse(1)
          val estimate = WideOrderSpill.retainedBytes(
            math.min(rows, Int.MaxValue.toLong).toInt,
            math.max(width, 1),
          )
          Some(query.memory.withReservation(estimate) {
            WideDistinct.count(batches, ordinal, kind)
          })
        case _ => None
    }
