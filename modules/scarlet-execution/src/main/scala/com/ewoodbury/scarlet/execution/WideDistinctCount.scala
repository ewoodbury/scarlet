package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, WideDistinct}
import com.ewoodbury.scarlet.core.internal.Plan
import com.ewoodbury.scarlet.core.{ColumnKind, Row}

/**
 * Exact distinct count of one int, long, float, double, string, date, timestamp, time, binary, or
 * uuid column.
 *
 * Nulls are skipped. An empty string counts. A plan that does not lower, or a column of an
 * unsupported kind, returns [[None]] so the action reruns on rows.
 */
private[execution] object WideDistinctCount:

  def count(plan: Plan[Row], ordinal: Int, query: QueryContext): Option[Long] =
    WideLowering.loweredColumn(plan, ordinal, query).flatMap { (op, kind) =>
      kind match
        // The group runs in the scan and on every worker. Its keys are the distinct values.
        // The staged group batches are held, so their arrays count while the keys are read.
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp if grouped(op, ordinal).isDefined =>
          grouped(op, ordinal).map { group =>
            val batches = Executor.batches(group, query)
            query.memory.holding(batches.iterator) { batches.iterator.map(presentKeys).sum }
          }
        // WideDistinct.count reserves each set size as it grows, so no
        // one-shot estimate is made here. The staged batches are held as well.
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid |
            ColumnKind.Float64 | ColumnKind.Float32 =>
          val batches = Executor.batches(op, query)
          Some(query.memory.holding(batches.iterator) {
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
