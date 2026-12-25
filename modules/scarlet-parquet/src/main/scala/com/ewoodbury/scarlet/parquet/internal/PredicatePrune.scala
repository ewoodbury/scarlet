package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.ColumnStatistics

/**
 * Sound row-group pruning for a pushed [[TablePredicate]]. A predicate returns `true` whenever the
 * file's statistics cannot prove the group empty, so a matching row is never dropped. Only
 * integer-like columns with min/max bounds and null counts are used; nulls never pass a numeric
 * compare, and `NOT` is never pruned.
 */
private[parquet] object PredicatePrune:

  def mayMatch(
      predicate: TablePredicate,
      schema: Vector[ColumnField],
      stats: Vector[ColumnStatistics],
  ): Boolean = predicate match
    case TablePredicate.Compare(column, op, value) =>
      compareMayMatch(column, op, value, schema, stats)
    case TablePredicate.IsNull(column) =>
      stats.find(_.name == column) match
        case Some(found) => !found.nullCount.contains(0L)
        case None => true
    case TablePredicate.IsNotNull(column) =>
      stats.find(_.name == column) match
        case Some(found) => !found.allNull
        case None => true
    case TablePredicate.And(left, right) =>
      mayMatch(left, schema, stats) && mayMatch(right, schema, stats)
    case TablePredicate.Or(left, right) =>
      mayMatch(left, schema, stats) || mayMatch(right, schema, stats)
    case TablePredicate.Not(_) => true

  private def compareMayMatch(
      column: String,
      op: TableCompareOp,
      value: Cell,
      schema: Vector[ColumnField],
      stats: Vector[ColumnStatistics],
  ): Boolean =
    val decided =
      for
        field <- schema.find(_.name == column)
        bound <- numericBound(field.kind, value)
        found <- stats.find(_.name == column)
      yield compareStats(op, bound, found)
    decided.getOrElse(true)

  private def compareStats(
      op: TableCompareOp,
      bound: Long,
      stats: ColumnStatistics,
  ): Boolean =
    if stats.allNull then false
    else
      op match
        case TableCompareOp.Gt => stats.max.forall(_ > bound)
        case TableCompareOp.Ge => stats.max.forall(_ >= bound)
        case TableCompareOp.Lt => stats.min.forall(_ < bound)
        case TableCompareOp.Le => stats.min.forall(_ <= bound)
        case TableCompareOp.Eq =>
          stats.min.forall(_ <= bound) && stats.max.forall(_ >= bound)
        case TableCompareOp.Ne =>
          !(stats.min.contains(bound) && stats.max.contains(bound))
        case TableCompareOp.Like | TableCompareOp.Unlike => true

  private def numericBound(kind: ColumnKind, value: Cell): Option[Long] =
    (kind, value) match
      case (ColumnKind.Int32, Cell.Int32(v)) => Some(v.toLong)
      case (ColumnKind.Int64, Cell.Int64(v)) => Some(v)
      case (ColumnKind.Date, Cell.Date(days)) => Some(days.toLong)
      case (ColumnKind.Timestamp, Cell.Timestamp(micros)) => Some(micros)
      case (ColumnKind.Time, Cell.Time(micros)) => Some(micros)
      case (ColumnKind.Decimal(_, scale), Cell.Decimal(_, cellScale, v)) if scale == cellScale =>
        Some(v)
      case _ => None
