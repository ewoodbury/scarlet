package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, ColumnExtremum}
import com.ewoodbury.scarlet.core.{ColumnKind, Plan, WideRow}

/**
 * Minimum or maximum of one numeric column of a wide row.
 *
 * Null slots are skipped. An empty column, or a column of only nulls, is zero. A plan that does
 * not lower, or a column of another kind, returns [[None]] so the action reruns on rows.
 */
private[execution] object WideExtremum:

  def minInt(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Int] =
    batches(plan, ordinal, ColumnKind.Int32, query).map(rows =>
      ColumnExtremum.minInt32(rows, ordinal),
    )

  def maxInt(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Int] =
    batches(plan, ordinal, ColumnKind.Int32, query).map(rows =>
      ColumnExtremum.maxInt32(rows, ordinal),
    )

  def minLong(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Long] =
    batches(plan, ordinal, ColumnKind.Int64, query).map(rows =>
      ColumnExtremum.minInt64(rows, ordinal),
    )

  def maxLong(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Long] =
    batches(plan, ordinal, ColumnKind.Int64, query).map(rows =>
      ColumnExtremum.maxInt64(rows, ordinal),
    )

  def minFloat(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Float] =
    batches(plan, ordinal, ColumnKind.Float32, query).map(rows =>
      ColumnExtremum.minFloat32(rows, ordinal),
    )

  def maxFloat(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Float] =
    batches(plan, ordinal, ColumnKind.Float32, query).map(rows =>
      ColumnExtremum.maxFloat32(rows, ordinal),
    )

  def minDouble(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Double] =
    batches(plan, ordinal, ColumnKind.Float64, query).map(rows =>
      ColumnExtremum.minFloat64(rows, ordinal),
    )

  def maxDouble(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Double] =
    batches(plan, ordinal, ColumnKind.Float64, query).map(rows =>
      ColumnExtremum.maxFloat64(rows, ordinal),
    )

  def minDecimal(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Long] =
    decimalBatches(plan, ordinal, query).map(rows => ColumnExtremum.minDecimal(rows, ordinal))

  def maxDecimal(plan: Plan[WideRow], ordinal: Int, query: QueryContext): Option[Long] =
    decimalBatches(plan, ordinal, query).map(rows => ColumnExtremum.maxDecimal(rows, ordinal))

  private def decimalBatches(
      plan: Plan[WideRow],
      ordinal: Int,
      query: QueryContext,
  ): Option[Vector[ColumnBatch]] =
    if (!query.conf.columnarExecution) then None
    else
      ColumnarPlanner.lower(plan, query).flatMap { op =>
        if (op.kind eq PhysicalOp.Kind.Columns) then
          WideLowering.fieldsOf(op).flatMap { fields =>
            if (ordinal >= 0 && ordinal < fields.size) then
              fields(ordinal).kind match
                case ColumnKind.Decimal(_, _) => Some(ColumnStage.batches(op, query).toVector)
                case _ => None
            else None
          }
        else None
      }

  private def batches(
      plan: Plan[WideRow],
      ordinal: Int,
      kind: ColumnKind,
      query: QueryContext,
  ): Option[Vector[ColumnBatch]] =
    if (!query.conf.columnarExecution) then None
    else
      ColumnarPlanner.lower(plan, query).flatMap { op =>
        if (op.kind eq PhysicalOp.Kind.Columns) then
          WideLowering.fieldsOf(op).flatMap { fields =>
            if (ordinal >= 0 && ordinal < fields.size && (fields(ordinal).kind == kind)) then
              Some(ColumnStage.batches(op, query).toVector)
            else None
          }
        else None
      }
