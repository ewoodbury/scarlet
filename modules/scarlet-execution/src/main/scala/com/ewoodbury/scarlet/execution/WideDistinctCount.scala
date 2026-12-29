package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, WideDistinct}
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
        // The group runs in the scan and on every worker. Its keys are the distinct values.
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp if grouped(op, ordinal).isDefined =>
          grouped(op, ordinal).map { group =>
            Executor.batches(group, query).iterator.map(presentKeys).sum
          }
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

  private def grouped(op: PhysicalOp, ordinal: Int): Option[PhysicalOp] =
    WideLowering
      .fieldsOf(op)
      .flatMap(fields => ColumnLower.lowerGroup(op, fields, Vector(ordinal), Vector.empty))

  /** Groups whose key is present: every group but the null one. */
  private def presentKeys(batch: ColumnBatch): Long =
    batch.columns.headOption.fold(0L) { key =>
      (0 until batch.length).count(key.isValid).toLong
    }
