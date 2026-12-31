package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.Cell

/**
 * Folds a [[ColumnExpr]] whose reads are scalar literals.
 *
 * The arithmetic is a one-row batch installed by [[register]]. Until that fold is installed, a
 * compute stays unfolded. Divide by zero and any other evaluation error stay unfolded. `AND` of
 * false is false and `OR` of true is true even when the other side is unknown.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object LiteralFold:

  private var batch: Option[(ColumnExpr, Vector[Option[ColumnLiteral]]) => Option[ColumnLiteral]] =
    None

  /** Installs the one-row batch fold. Later calls replace the previous function. */
  private[scarlet] def register(
      fold: (ColumnExpr, Vector[Option[ColumnLiteral]]) => Option[ColumnLiteral],
  ): Unit =
    batch = Some(fold)

  def expr(expr: ColumnExpr, cols: Vector[Option[ColumnLiteral]]): Option[ColumnLiteral] =
    batch match
      case Some(fold) =>
        try fold(expr, cols)
        catch case _: IllegalArgumentException | _: ArithmeticException => None
      case None => None

  def cellOf(literal: ColumnLiteral): Option[Cell] = literal match
    case ColumnLiteral.Int32(value) => Some(Cell.Int32(value))
    case ColumnLiteral.Int64(value) => Some(Cell.Int64(value))
    case ColumnLiteral.Float64(value) => Some(Cell.Float64(value))
    case ColumnLiteral.Float32(value) => Some(Cell.Float32(value))
    case ColumnLiteral.Bool(value) => Some(Cell.Bool(value))
    case ColumnLiteral.Decimal(precision, scale, value) =>
      Some(Cell.Decimal(precision, scale, value))
    case ColumnLiteral.WideDecimal(precision, scale, value) =>
      Some(Cell.WideDecimal(precision, scale, value))
    case ColumnLiteral.Utf8(value) => Some(Cell.Utf8(value))
    case ColumnLiteral.Date(value) => Some(Cell.Date(value))
    case ColumnLiteral.Timestamp(value) => Some(Cell.Timestamp(value))
    case ColumnLiteral.Time(value) => Some(Cell.Time(value))
    case ColumnLiteral.Binary(value) => Some(Cell.Binary(value))
    case ColumnLiteral.Uuid(msb, lsb) => Some(Cell.Uuid(msb, lsb))
    case _ => None

  def same(left: ColumnLiteral, right: ColumnLiteral): Boolean = (left, right) match
    case (ColumnLiteral.Int32(a), ColumnLiteral.Int32(b)) => a == b
    case (ColumnLiteral.Int64(a), ColumnLiteral.Int64(b)) => a == b
    case (ColumnLiteral.Float64(a), ColumnLiteral.Float64(b)) => a == b
    case (ColumnLiteral.Float32(a), ColumnLiteral.Float32(b)) => a == b
    case (ColumnLiteral.Bool(a), ColumnLiteral.Bool(b)) => a == b
    case (ColumnLiteral.Utf8(a), ColumnLiteral.Utf8(b)) => a.compareTo(b) == 0
    case (
          ColumnLiteral.Decimal(leftPrecision, leftScale, leftValue),
          ColumnLiteral.Decimal(rightPrecision, rightScale, rightValue),
        ) =>
      leftPrecision == rightPrecision && leftScale == rightScale && leftValue == rightValue
    case (
          ColumnLiteral.WideDecimal(leftPrecision, leftScale, leftValue),
          ColumnLiteral.WideDecimal(rightPrecision, rightScale, rightValue),
        ) =>
      leftPrecision == rightPrecision && leftScale == rightScale &&
      leftValue.compareTo(rightValue) == 0
    case (ColumnLiteral.Date(a), ColumnLiteral.Date(b)) => a == b
    case (ColumnLiteral.Timestamp(a), ColumnLiteral.Timestamp(b)) => a == b
    case (ColumnLiteral.Time(a), ColumnLiteral.Time(b)) => a == b
    case (ColumnLiteral.Binary(a), ColumnLiteral.Binary(b)) => a == b
    case (ColumnLiteral.Uuid(aMsb, aLsb), ColumnLiteral.Uuid(bMsb, bLsb)) =>
      aMsb == bMsb && aLsb == bLsb
    case _ => false
