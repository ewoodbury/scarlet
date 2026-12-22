package com.ewoodbury.scarlet.parquet

import com.ewoodbury.scarlet.core.*

/**
 * Evaluates a pushed [[TablePredicate]] over decoded predicate columns. A result of `None` means
 * the predicate cannot be decided for this row from the available columns or kind; the caller
 * keeps the row, so a row that might match is never dropped. The engine still evaluates the full
 * residual filter, so a `true` for a row that cannot match is harmless.
 */
private[parquet] object ParquetPredicateEval:

  def eval(
      predicate: TablePredicate,
      columns: Map[String, WideColumn],
      row: Int,
  ): Option[Boolean] = predicate match
    case TablePredicate.Compare(column, op, literal) =>
      columns.get(column).flatMap(compare(_, op, literal, row))
    case TablePredicate.IsNull(column) =>
      columns.get(column).map(column => !column.isPresent(row))
    case TablePredicate.IsNotNull(column) =>
      columns.get(column).map(column => column.isPresent(row))
    case TablePredicate.And(left, right) =>
      (eval(left, columns, row), eval(right, columns, row)) match
        case (Some(false), _) | (_, Some(false)) => Some(false)
        case (Some(true), Some(true)) => Some(true)
        case _ => None
    case TablePredicate.Or(left, right) =>
      (eval(left, columns, row), eval(right, columns, row)) match
        case (Some(true), _) | (_, Some(true)) => Some(true)
        case (Some(false), Some(false)) => Some(false)
        case _ => None
    case TablePredicate.Not(input) =>
      eval(input, columns, row).map(value => !value)

  private def compare(
      column: WideColumn,
      op: TableCompareOp,
      literal: Cell,
      row: Int,
  ): Option[Boolean] =
    val kind = column.field.kind
    val absence = kind != ColumnKind.Bool && op == TableCompareOp.Ne && literal == Cell.Bool(false)
    if !column.isPresent(row) then Some(absence)
    else if absence then Some(false)
    else
      (kind, column.cell(row), literal) match
        case (ColumnKind.Int32, Cell.Int32(value), Cell.Int32(constant)) =>
          signed(op, java.lang.Integer.compare(value, constant))
        case (ColumnKind.Int64, Cell.Int64(value), Cell.Int64(constant)) =>
          signed(op, java.lang.Long.compare(value, constant))
        case (ColumnKind.Float64, Cell.Float64(value), Cell.Float64(constant)) =>
          if java.lang.Double.isNaN(value) || java.lang.Double.isNaN(constant) then None
          else floatCompare(op, value, constant)
        case (ColumnKind.Float32, Cell.Float32(value), Cell.Float32(constant)) =>
          if java.lang.Float.isNaN(value) || java.lang.Float.isNaN(constant) then None
          else floatCompare(op, value.toDouble, constant.toDouble)
        case (ColumnKind.Bool, Cell.Bool(value), Cell.Bool(constant)) =>
          op match
            case TableCompareOp.Eq => Some(value == constant)
            case TableCompareOp.Ne => Some(value != constant)
            case _ => None
        case (ColumnKind.Utf8, Cell.Utf8(value), Cell.Utf8(constant)) =>
          textCompare(op, value, constant)
        case (
              ColumnKind.Decimal(_, _),
              Cell.Decimal(_, valueScale, value),
              Cell.Decimal(_, literalScale, constant),
            ) =>
          signed(op, DecimalRules.compare(value, valueScale, constant, literalScale))
        case (ColumnKind.Date, Cell.Date(value), Cell.Date(constant)) =>
          signed(op, java.lang.Integer.compare(value, constant))
        case (ColumnKind.Timestamp, Cell.Timestamp(value), Cell.Timestamp(constant)) =>
          signed(op, java.lang.Long.compare(value, constant))
        case (ColumnKind.Time, Cell.Time(value), Cell.Time(constant)) =>
          signed(op, java.lang.Long.compare(value, constant))
        case (ColumnKind.Binary, Cell.Binary(value), Cell.Binary(constant)) =>
          op match
            case TableCompareOp.Eq => Some(value == constant)
            case TableCompareOp.Ne => Some(value != constant)
            case _ => None
        case (ColumnKind.Uuid, Cell.Uuid(msb, lsb), Cell.Uuid(constantMsb, constantLsb)) =>
          op match
            case TableCompareOp.Eq => Some(msb == constantMsb && lsb == constantLsb)
            case TableCompareOp.Ne => Some(msb != constantMsb || lsb != constantLsb)
            case _ => None
        case _ => None

  private def signed(op: TableCompareOp, order: Int): Option[Boolean] = op match
    case TableCompareOp.Gt => Some(order > 0)
    case TableCompareOp.Ge => Some(order >= 0)
    case TableCompareOp.Lt => Some(order < 0)
    case TableCompareOp.Le => Some(order <= 0)
    case TableCompareOp.Eq => Some(order == 0)
    case TableCompareOp.Ne => Some(order != 0)
    case TableCompareOp.Like | TableCompareOp.Unlike => None

  private def floatCompare(
      op: TableCompareOp,
      value: Double,
      constant: Double,
  ): Option[Boolean] = op match
    case TableCompareOp.Gt => Some(value > constant)
    case TableCompareOp.Ge => Some(value >= constant)
    case TableCompareOp.Lt => Some(value < constant)
    case TableCompareOp.Le => Some(value <= constant)
    case TableCompareOp.Eq => Some(value == constant)
    case TableCompareOp.Ne => Some(value != constant)
    case TableCompareOp.Like | TableCompareOp.Unlike => None

  private def textCompare(
      op: TableCompareOp,
      value: String,
      constant: String,
  ): Option[Boolean] = op match
    case TableCompareOp.Gt => Some(TextRule.compare(value, constant) > 0)
    case TableCompareOp.Ge => Some(TextRule.compare(value, constant) >= 0)
    case TableCompareOp.Lt => Some(TextRule.compare(value, constant) < 0)
    case TableCompareOp.Le => Some(TextRule.compare(value, constant) <= 0)
    case TableCompareOp.Eq => Some(value == constant)
    case TableCompareOp.Ne => Some(value != constant)
    case TableCompareOp.Like => Some(LikeMatch.matches(value, constant))
    case TableCompareOp.Unlike => Some(!LikeMatch.matches(value, constant))
