package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, ColumnExtremum}
import com.ewoodbury.scarlet.core.internal.Plan
import com.ewoodbury.scarlet.core.{Cell, ColumnKind, Row}

/**
 * Minimum or maximum of one numeric column of a wide row.
 *
 * Null slots are skipped. An empty column, or a column of only nulls, is zero. A plan that does
 * not lower, or a column of another kind, returns [[None]] so the action reruns on rows.
 */
private[execution] object WideExtremum:

  def minInt(plan: Plan[Row], ordinal: Int, query: QueryContext): Option[Int] =
    footerInt(plan, ordinal, least = true).orElse(
      batches(plan, ordinal, ColumnKind.Int32, query).map(rows =>
        ColumnExtremum.minInt32(rows, ordinal),
      ),
    )

  def maxInt(plan: Plan[Row], ordinal: Int, query: QueryContext): Option[Int] =
    footerInt(plan, ordinal, least = false).orElse(
      batches(plan, ordinal, ColumnKind.Int32, query).map(rows =>
        ColumnExtremum.maxInt32(rows, ordinal),
      ),
    )

  def minLong(plan: Plan[Row], ordinal: Int, query: QueryContext): Option[Long] =
    footerLong(plan, ordinal, least = true).orElse(
      batches(plan, ordinal, ColumnKind.Int64, query).map(rows =>
        ColumnExtremum.minInt64(rows, ordinal),
      ),
    )

  def maxLong(plan: Plan[Row], ordinal: Int, query: QueryContext): Option[Long] =
    footerLong(plan, ordinal, least = false).orElse(
      batches(plan, ordinal, ColumnKind.Int64, query).map(rows =>
        ColumnExtremum.maxInt64(rows, ordinal),
      ),
    )

  /** The action's empty-column value is zero, matching the scan extremum kernels. */
  private def footerInt(plan: Plan[Row], ordinal: Int, least: Boolean): Option[Int] =
    TableScanFooter.footerExtremum(plan, ordinal, least).flatMap {
      case Cell.Int32(value) => Some(value)
      case Cell.Null => Some(0)
      case _ => None
    }

  private def footerLong(plan: Plan[Row], ordinal: Int, least: Boolean): Option[Long] =
    TableScanFooter.footerExtremum(plan, ordinal, least).flatMap {
      case Cell.Int64(value) => Some(value)
      case Cell.Null => Some(0L)
      case _ => None
    }

  private def batches(
      plan: Plan[Row],
      ordinal: Int,
      kind: ColumnKind,
      query: QueryContext,
  ): Option[Vector[ColumnBatch]] =
    WideLowering.loweredColumn(plan, ordinal, query).flatMap { (op, fieldKind) =>
      if (fieldKind == kind) then Some(Executor.batches(op, query).toVector) else None
    }
